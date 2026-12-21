import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { expect, test } from "bun:test";
import { application } from "../fixtures/application";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { FakeBookTorrentClient, bookTorrentMetainfo, silentMp3, startBookTorrentFixture } from "../mocks/book-torrent";
import { startMockTorznab } from "../mocks/torznab";

async function waitFor(file: string, needle: string) {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if ((await readFile(file, "utf8").catch(() => "")).split("\n").includes(needle)) return;
    await Bun.sleep(20);
  }
  throw new Error(`Missing checkpoint ${needle}`);
}
const scenarios = [
  "audio:selection",
  "external-snatch",
  "download:inspect",
  "asset-publication",
].map((boundary) => ({ boundary, mode: "kill" }));
scenarios.push(
  { boundary: "audio:selection", mode: "takeover" },
  { boundary: "before-publication", mode: "takeover" },
  { boundary: "audio:selection", mode: "cancel" },
  { boundary: "audio:selection", mode: "cancel-retry" },
  { boundary: "before-snatch", mode: "cancel-retry" },
  { boundary: "asset-publication", mode: "cancel-retry" }
);
for (const { boundary, mode, layout } of scenarios.flatMap(scenario =>
  (["fresh","converted"] as const).map(layout => ({...scenario,layout})))) {
  test(`real media pipeline survives ${mode} at ${boundary} (${layout})`, async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), "podible-media-crash-"));
    const audio = silentMp3();
    const a = bookTorrentMetainfo("part-a.mp3", audio),
      b = bookTorrentMetainfo("part-b.mp3", audio);
    const hashes = [a, b].map(infoHashFromTorrentBytes);
    const torznab = startMockTorznab({
      results: ["a", "b"].map((id, index) => ({
        title: `Red Rising Part ${index + 1} [MP3]`,
        torrentId: id,
        size: audio.length
      })),
      torrents: { a, b }
    });
    const bookTorrentClient = new FakeBookTorrentClient(path.join(root, "library"), {
      contents: {
        [hashes[0]!]: { "part-a.mp3": audio },
        [hashes[1]!]: { "part-b.mp3": audio },
      },
    });
    const torrentServer = startBookTorrentFixture(bookTorrentClient);
    await writeFile(`${root}/book-torrent-url`, torrentServer.url);
    const file = path.join(root,"domain.sqlite");
    const db = application(file,layout);
    db.exec("PRAGMA busy_timeout=5000");
    const repo = testStores(db);
    repo.settings.updateSettings(
      defaultSettings({
        torznab: [{ name: "mock", baseUrl: torznab.baseUrl }],
        rtorrent: { transport: "http-xmlrpc", url: "http://127.0.0.1:1/legacy-must-not-be-used", username: "", password: "" },
        agents: { apiKey: "fixture-not-a-real-key" },
        libraryRoot: path.join(root, "library"),
        polling: { rtorrentMs: 50 }
      })
    );
    const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
    const acquire = repo.jobs.createJob({ type: "acquire", bookId: book.id, payload: { bookId: book.id, media: ["audio"] } });
    const launch = (stop: string) =>
      Bun.spawn([process.execPath, "run", "test/fixtures/media-execution-process.ts", root, stop], {
        cwd: path.resolve(import.meta.dir, "../.."),
        stdout: "pipe",
        stderr: "pipe"
      });
    const first = launch(boundary);
    let second: ReturnType<typeof launch> | undefined;
    try {
      await waitFor(`${root}/events`, boundary);
      if (boundary === "external-snatch") {
        expect(bookTorrentClient.adds).toEqual([hashes[0]!]);
        expect(repo.bookReleases.forBook(book.id)).toHaveLength(0);
        expect(repo.bookTorrents.get(hashes[0]!)).toMatchObject({ book_id: book.id, releaseIds: [] });
        expect(await bookTorrentClient.inspect({ clientId: bookTorrentClient.id, nativeId: hashes[0]! }))
          .toMatchObject({ state: "inactive", complete: false });
      }
      if (mode === "cancel" || mode === "cancel-retry") {
        if (boundary === "asset-publication") {
          const asset = repo.assets.listAssetsByBook(book.id)[0]!;
          expect(repo.assets.producerForAsset(asset.id)).toBe(acquire.id);
        }
        repo.jobs.markJobCancelled(acquire.id, "User cancelled");
        await writeFile(`${root}/resume`, "yes");
        first.kill("SIGCONT");
        const exit = await Promise.race([first.exited, Bun.sleep(5_000).then(() => -1)]);
        if (exit === -1) throw new Error(JSON.stringify({ jobs: repo.jobs.listRecentJobs(100),
          log: await readFile(`${root}/worker.log`, "utf8").catch(() => "") }));
        expect(exit).toBe(0);
        expect(repo.jobs.getJob(acquire.id)?.status).toBe("cancelled");
        if (boundary !== "asset-publication") {
          expect(repo.bookReleases.forBook(book.id)).toHaveLength(0);
          expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(0);
          expect(bookTorrentClient.adds).toHaveLength(0);
        }
        if (mode === "cancel") return;
        repo.jobs.retryJob(acquire.id);
      }
      // Takeover boundaries suspend the first worker at the checkpoint itself.
      if (mode !== "takeover") first.kill("SIGKILL");
      if (mode !== "takeover") await first.exited;
      if (mode !== "takeover") await writeFile(`${root}/resume`, "yes");
      // Only the stopped process owns leases here. Expire those explicitly
      // instead of racing live workers' synchronous probes against a 300 ms lease.
      if (mode === "kill" || mode === "takeover")
        expect(db.run("UPDATE operations SET due_ms=0 WHERE status='running'").changes).toBeGreaterThan(0);
      second = launch("");
      const exit = await Promise.race([second.exited, Bun.sleep(15_000).then(() => -1)]);
      if (exit !== 0) {
        if (exit === -1) second.kill("SIGKILL");
        throw new Error([await new Response(second.stderr).text(),
          await readFile(`${root}/worker.log`, "utf8").catch(() => "")].join("\n"));
      }
      if (mode === "takeover") {
        await writeFile(`${root}/resume`, "yes");
        first.kill("SIGCONT");
        expect(await Promise.race([first.exited, Bun.sleep(5_000).then(() => -1)])).toBe(0);
      }
      const researchCount = mode === "cancel-retry" && boundary !== "asset-publication" ? 2 : 1;
      expect(torznab.searches).toHaveLength(researchCount);
      expect([...bookTorrentClient.adds].sort()).toEqual([...hashes].sort());
      if (boundary === "external-snatch")
        expect(bookTorrentClient.addAttempts.filter((hash) => hash === hashes[0])).toHaveLength(1);
      for (const hash of hashes) {
        const binding = repo.bookTorrents.get(hash);
        expect(binding).toMatchObject({ book_id: book.id, client_id: bookTorrentClient.id, relative_path: hash });
        const files = await bookTorrentClient.files({ clientId: bookTorrentClient.id, nativeId: hash });
        expect(files).toHaveLength(1);
        expect(files[0]!.path).toStartWith(path.join(binding!.root_path, hash) + path.sep);
      }
      expect(repo.bookReleases.forBook(book.id)).toHaveLength(2);
      const manifestations = repo.assets.listManifestationsByBook(book.id);
      expect(manifestations).toHaveLength(1);
      const assets = repo.assets.listAssetsByManifestation(manifestations[0]!.id);
      expect(assets.map(asset => asset.sequence_in_manifestation)).toEqual([0, 1]);
      expect(assets.map(asset => repo.bookReleases.get(asset.source_release_id!)!.info_hash)).toEqual(hashes);
      expect(assets.map(asset => repo.assets.producerForAsset(asset.id))).toEqual([acquire.id, acquire.id]);
      expect(repo.downloads.listDownloads().map(({ job_id, part, info_hash }) => ({ job_id, part, info_hash })))
        .toEqual(hashes.map((info_hash, part) => ({ job_id: acquire.id, part, info_hash })));
      expect(repo.jobs.listRecentJobs(100)).toEqual([
        expect.objectContaining({ id: acquire.id, type: "acquire", status: "succeeded" })
      ]);
      expect(repo.jobs.bookReservations(book.id,["audio"])).toEqual([]);
      expect(db.query("SELECT id FROM lifecycle_acquisitions WHERE status='open'").all()).toEqual([]);
      expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
      const events = (await readFile(`${root}/events`, "utf8")).split("\n");
      expect(events.filter((event) => event === "audio:selection")).toHaveLength(researchCount);
    } finally {
      first.kill("SIGKILL");
      second?.kill("SIGKILL");
      await first.exited;
      if (second) await second.exited;
      torznab.stop();
      torrentServer.stop();
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  }, 25_000);
}
