import { describe, expect, spyOn, test } from "bun:test";
import bencode from "bencode";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { MockBookTorrentClient } from "../mocks/book-torrents";

import { initializeApplication, openDatabase } from "../../src/db";
import { importParts } from "../fixtures/cutover/import-parts";
import { legacyWriterCommands } from "../fixtures/jobs";
import { upgradeInstallation } from "../../scripts/prepare-multipart";
import { bookDownloadClient } from "../../src/media/book-torrents";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { importReleaseFromPath } from "../../src/library/importer";
import { bookManualSelectionKey, bookUpgradeKey, stageBookUpgrade } from "../../src/library/quality-state";
import { PENDING_EDITION_SCORE } from "../../src/library/asset-selection";
import { runSearch, runSnatch, runSnatchGroup, triggerAutoAcquire } from "../../src/library/service";
import * as service from "../../src/library/service";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";

describe("search ranking", () => {
  test("penalizes box-set style matches", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((async () =>
      new Response(
        `<?xml version="1.0"?>
<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel>
  <item>
    <title>Dune [ENG / M4B]</title>
    <enclosure url="https://example.com/dune.torrent" length="100" />
    <torznab:attr name="infohash" value="0123456789abcdef0123456789abcdef01234567" />
    <torznab:attr name="seeders" value="5" />
  </item>
  <item>
    <title>Dune Complete Box Set [ENG / MP3]</title>
    <enclosure url="https://example.com/box.torrent" length="50" />
    <torznab:attr name="infohash" value="89abcdef0123456789abcdef0123456789abcdef" />
    <torznab:attr name="seeders" value="80" />
  </item>
</channel></rss>`,
        { headers: { "Content-Type": "application/rss+xml" } }
      )) as unknown) as typeof fetch;

    try {
      const settings = defaultSettings({
        torznab: [{ name: "mock", baseUrl: "http://mock.local" }],
      });
      const ranked = await runSearch(settings, { query: "Dune", media: "audio" });
      expect(ranked).toHaveLength(2);
      expect(ranked[0]?.title).toBe("Dune [ENG / M4B]");
      expect(ranked[1]?.title).toContain("Box Set");
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  test("ranks requested media first without withholding other evidence from the agent", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((async () =>
      new Response(
        `<?xml version="1.0"?>
<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel>
  <item>
    <title>Great Big Beautiful Life by Emily Henry [ENG / EPUB]</title>
    <enclosure url="https://example.com/epub.torrent" length="100" />
    <torznab:attr name="infohash" value="0123456789abcdef0123456789abcdef01234567" />
    <torznab:attr name="seeders" value="900" />
  </item>
  <item>
    <title>Great Big Beautiful Life by Emily Henry [ENG / M4B]</title>
    <enclosure url="https://example.com/m4b.torrent" length="100" />
    <torznab:attr name="infohash" value="89abcdef0123456789abcdef0123456789abcdef" />
    <torznab:attr name="seeders" value="1" />
  </item>
</channel></rss>`,
        { headers: { "Content-Type": "application/rss+xml" } }
      )) as unknown) as typeof fetch;

    try {
      const settings = defaultSettings({
        torznab: [{ name: "mock", baseUrl: "http://mock.local" }],
      });

      const audio = await runSearch(settings, { query: "Great Big Beautiful Life Emily Henry", media: "audio" });
      expect(audio).toHaveLength(2);
      expect(audio[0]?.title).toContain("/ M4B");
      expect(audio[1]?.title).toContain("/ EPUB");

      const ebook = await runSearch(settings, { query: "Great Big Beautiful Life Emily Henry", media: "ebook" });
      expect(ebook).toHaveLength(2);
      expect(ebook[0]?.title).toContain("/ EPUB");
      expect(ebook[1]?.title).toContain("/ M4B");
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  test("keeps category-scoped results whose titles omit format markers", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((async () =>
      new Response(
        `<?xml version="1.0"?>
<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel>
  <item>
    <title>Foundation by Isaac Asimov</title>
    <enclosure url="https://example.com/foundation.torrent" length="100" />
    <torznab:attr name="seeders" value="20" />
  </item>
  <item>
    <title>Foundation by Isaac Asimov [ENG / EPUB]</title>
    <enclosure url="https://example.com/foundation-epub.torrent" length="100" />
    <torznab:attr name="seeders" value="1" />
  </item>
  <item>
    <title>Foundation by Isaac Asimov [ENG / M4B]</title>
    <enclosure url="https://example.com/foundation-m4b.torrent" length="100" />
  </item>
</channel></rss>`,
        { headers: { "Content-Type": "application/rss+xml" } }
      )) as unknown) as typeof fetch;

    try {
      const settings = defaultSettings({
        torznab: [{ name: "mock", baseUrl: "http://mock.local", categories: { ebook: "7000" } }],
      });
      const ebook = await runSearch(settings, { query: "Foundation Isaac Asimov", media: "ebook" });
      expect(ebook.map((result) => result.title)).toEqual([
        "Foundation by Isaac Asimov [ENG / EPUB]",
        "Foundation by Isaac Asimov",
        "Foundation by Isaac Asimov [ENG / M4B]",
      ]);
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

});

function makeTorrentBytes(name: string): Uint8Array {
  return bencode.encode({ announce: "http://tracker/", info: {
    name, length: 10, "piece length": 16384, pieces: Buffer.from("12345678901234567890"),
  } });
}

describe("snatch transport", () => {
  async function fixture(clientId?:string) {
    const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "book-snatch-")));
    const db = openDatabase(":memory:");
    const repo = new BooksRepo(db);
    const book = repo.catalog.createBook({ title: "Red Rising", author: "Pierce Brown" });
    const settings = defaultSettings({ libraryRoot: root, rtorrent: { url: "http://never-legacy.invalid/RPC2" } });
    const client = new MockBookTorrentClient(path.join(root, ".podible", "downloads"),clientId);
    const originalFetch = globalThis.fetch;
    const torrents = new Map<string, Uint8Array>();
    let requests = 0;
    globalThis.fetch = (async (input: unknown) => {
      if (!String(input).startsWith("https://fixture.invalid/")) throw new Error("Unexpected non-metainfo request");
      requests++;
      return new Response(torrents.get(String(input)) ?? makeTorrentBytes(String(input).split("/").at(-1)!), {
        headers: { "Content-Type": "application/x-bittorrent" },
      });
    }) as typeof fetch;
    return {
      db, repo, book, settings, client, torrents, requests: () => requests,
      snatch: (overrides: Partial<Parameters<typeof runSnatch>[2]> = {}) => runSnatch(repo, settings, {
        bookId: book.id, provider: "fixture", title: "Red Rising", mediaType: "audio",
        url: "https://fixture.invalid/book.mp3", ...overrides,
      }, { bookTorrentClient: client }),
      async close() { globalThis.fetch = originalFetch; db.close(); await fs.rm(root, { recursive: true, force: true }); },
    };
  }

  for (const scenario of ["last reader","restart","other reader","independent","hold"] as const)
    test("withdrawal during book inspection: " + scenario, async () => {
      const f = await fixture();
      try {
        const {repo,book,client,settings} = f;
        const reader = repo.identity.upsertUser({provider:"local",providerUserId:"one",username:"one"});
        repo.catalog.recordRequest(book.id,reader.id);
        if (scenario === "other reader") {
          const other = repo.identity.upsertUser({provider:"local",providerUserId:"two",username:"two"});
          repo.catalog.recordRequest(book.id,other.id);
        }
        const {release,jobId} = await runSnatch(repo,settings,{
          bookId:book.id,provider:"fixture",title:book.title,mediaType:"ebook",url:"https://fixture.invalid/book.pdf",
        },{automatic:true,requiresDemand:true,bookTorrentClient:client});
        const record = client.records.get(release.info_hash)!;
        await fs.writeFile(record.files[0]!.path,"%PDF-1.4\n%");
        Object.assign(record.snapshot,{complete:true,state:"seeding",bytesDone:10});
        const tick = () => operationDispatcher({repo:new BooksRepo(f.db),getSettings:()=>settings,
          bookTorrentClient:client,downloadNetworkAvailable:async () => true,onLog() {}})();
        const files = client.files.bind(client);
        client.files = async ref => {
          expect(repo.bookReleases.get(release.id)?.status).toBe("downloaded");
          if (scenario === "independent") repo.authorizeDownload(jobId!,release.id);
          if (scenario === "hold")
            f.db.run("UPDATE lifecycle_acquisitions SET authority='unknown' WHERE id=?",["book:"+release.id]);
          expect(repo.catalog.withdrawRequest(book.id,reader.id)).toBe(true);
          client.files = files;
          if (scenario === "restart") throw new Error("Interrupted inspection");
          return files(ref);
        };
        if (scenario === "restart") {
          await expect(tick()).rejects.toThrow("Interrupted inspection");
          f.db.run("UPDATE operations SET due_ms=0 WHERE stage='inspect'");
        }
        expect(await tick()).toBe(true);
        if (scenario === "hold") {
          const id = repo.getJobExecution(jobId!)!.run_id;
          expect(repo.operations.get(id)).toMatchObject({stage:"inspect",status:"waiting"});
          expect(repo.bookReleases.get(release.id)?.status).toBe("downloaded");
          expect(repo.assets.findAssetByImportKey("import:"+jobId)).toBeNull();
          repo.catalog.recordRequest(book.id,reader.id);
          f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[id]);
          expect(await tick()).toBe(true);
        }
        const keep = scenario === "independent" || scenario === "other reader" || scenario === "hold";
        expect(repo.getJobStatus(jobId!)).toBe(keep ? "succeeded" : "cancelled");
        expect(Boolean(repo.assets.editions(book.id).ebook)).toBe(keep);
        expect(Boolean(repo.assets.findAssetByImportKey("import:"+jobId))).toBe(keep);
        expect(repo.listJobsByType("acquire")).toHaveLength(0);
        expect(client.controls).toEqual([]);
        expect(await fs.readFile(record.files[0]!.path,"utf8")).toBe("%PDF-1.4\n%");
      } finally { await f.close(); }
    });

  test.each([1,2])("returning demand publishes committed files without another search (%i parts)", async count => {
    const f = await fixture();
    try {
      const {repo,book,client,settings} = f;
      const reader = repo.identity.upsertUser({provider:"local",providerUserId:"one",username:"one"});
      repo.catalog.recordRequest(book.id,reader.id);
      const {results,manifestationId} = await runSnatchGroup(repo,settings,{
        bookId:book.id,mediaType:"ebook",manifestation:{label:null,editionNote:null},forceManifestation:true,
        parts:Array.from({length:count},(_,i) => ({provider:"fixture",title:book.title,url:"https://fixture.invalid/book-"+i+".pdf"})),
      },{automatic:true,requiresDemand:true,bookTorrentClient:client});
      expect(repo.getJsonState(bookUpgradeKey(manifestationId!))).toMatchObject({status:"staged",parts:count});
      const ids = [];
      for (const [index,{release,jobId}] of results.entries()) {
        const source = client.records.get(release.info_hash)!.files[0]!.path;
        await fs.writeFile(source,"%PDF-1.4\n%");
        // Lose the acknowledgement after the file transaction but before quality review.
        f.db.run("UPDATE operations SET stage='inspect',state_json=? WHERE id=?",
          [JSON.stringify({v:1,release:release.id,hash:release.info_hash}),repo.getJobExecution(jobId!)!.run_id]);
        const asset = await importReleaseFromPath(repo,release,source,settings.libraryRoot,{
          producerJobId:jobId!,manifestationId,sequenceInManifestation:index,
        });
        ids.push(asset.assetId);
      }
      expect(repo.assets.editions(book.id).ebook).toBeNull();
      client.records.clear();
      expect(repo.catalog.withdrawRequest(book.id,reader.id)).toBe(true);
      const tick = operationDispatcher({repo:new BooksRepo(f.db),getSettings:()=>settings,
        bookTorrentClient:client,downloadNetworkAvailable:async () => true,onLog() {}});
      for (let i=0;i<results.length;i++) expect(await tick()).toBe(true);
      for (const [index,{release,jobId}] of results.entries()) {
        expect(repo.getJobStatus(jobId!)).toBe("succeeded");
        expect(repo.bookReleases.get(release.id)?.status).toBe("imported");
        expect(repo.assets.findAssetByProducer(jobId!)?.id).toBe(ids[index]);
      }
      expect(repo.assets.editions(book.id).ebook).toBeNull();
      const search = spyOn(service,"runSearchBatch").mockResolvedValue({results:[],failures:[]});
      try {
        repo.catalog.recordRequest(book.id,reader.id);
        const renewed = triggerAutoAcquire(repo,book.id,["ebook"]);
        expect(await tick()).toBe(true);
        expect(repo.getJobStatus(renewed)).toBe("succeeded");
        expect(repo.getJsonState(bookUpgradeKey(manifestationId!))).toMatchObject({
          status:"active",reason:"Verified initial edition",
        });
        const active = repo.assets.editions(book.id).ebook;
        expect(active?.manifestation.id).toBe(manifestationId!);
        expect(active?.containers.map(row => row.id)).toEqual(ids);
        expect(search).not.toHaveBeenCalled();
        expect(repo.listJobsByType("download")).toHaveLength(count);
        expect(client.adds).toHaveLength(count);
      } finally { search.mockRestore(); }
    } finally { await f.close(); }
  });

  test("retrying a withdrawn part cannot compete with a replacement multipart edition", async () => {
    const f = await fixture();
    try {
      const { repo, book, client, settings } = f;
      const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "one", username: "one" });
      async function acquire(names: string[]) {
        repo.catalog.recordRequest(book.id, reader.id);
        const parent = triggerAutoAcquire(repo, book.id, ["audio"]);
        const id = repo.getJobExecution(parent)!.run_id;
        const claim = repo.operations.claim("acquire", { id, concurrency: 1, leaseMs: 30_000 })!;
        const parts = names.map(name => ({
          provider: "fixture", title: book.title, url: "https://fixture.invalid/" + name + ".mp3",
        }));
        const group = await runSnatchGroup(repo, settings, {
          bookId: book.id, mediaType: "audio", manifestation: { label: null, editionNote: null }, parts,
        }, {
          automatic: true, requiresDemand: true, bookTorrentClient: client,
          registration: { previousJobId: parent, restore: () => undefined, pin() {}, bound() {} },
          selectedCopiesByPart: parts.map(part => ({
            selected: { ...part, mediaType: "audio", guid: null, infoHash: null, sizeBytes: 10,
              seeders: 1, leechers: 0, raw: {} }, alternatives: [],
          })),
        });
        repo.operations.advance(claim, () => ({ to: "done" }));
        expect(repo.getJobStatus(parent)).toBe("succeeded");
        return group.results.map(part => part.jobId!);
      }
      const original = await acquire(["A", "B"]);
      expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
      const tick = operationDispatcher({ repo, getSettings: () => settings, bookTorrentClient: client });
      for (const job of original) {
        expect(await tick()).toBe(true);
        expect(repo.getJobStatus(job)).toBe("cancelled");
      }
      const replacement = await acquire(["C", "D"]);
      const restarted = new BooksRepo(f.db);
      const owners = () => restarted.bookReservations(book.id, ["audio"])!.map(row => row.job);
      expect(owners()).toEqual(replacement);
      expect(() => restarted.retryJob(original[0]!)).toThrow();
      expect(triggerAutoAcquire(restarted, book.id, ["audio"])).toBe(replacement[0]!);
      expect(owners()).toEqual(replacement);
      for (const job of original) expect(restarted.getJobStatus(job)).toBe("cancelled");
    } finally { await f.close(); }
  });

  test("multipart backfill rejoins the withdrawn sibling despite older cancelled writers for both releases", async () => {
    const f = await fixture();
    try {
      const { repo, book, client, settings } = f;
      const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "one", username: "one" });
      const parts = ["A", "B"].map(name => ({
        provider: "fixture", title: book.title, url: `https://fixture.invalid/${name}.pdf`, mediaType: "ebook" as const,
        guid: null, infoHash: null, sizeBytes: 10, seeders: 1, leechers: 0, raw: {},
      }));
      // Reproduce the old writer history explicitly. Current group selection may
      // legitimately reuse a cancelled edition instead of creating the second one.
      async function legacyHandoff() {
        repo.catalog.recordRequest(book.id, reader.id);
        const parent = repo.createJob({ type: "acquire", bookId: book.id, payload: { bookId: book.id, media: ["ebook"] } });
        const claim = repo.operations.claim("acquire", {
          id: repo.getJobExecution(parent.id)!.run_id, concurrency: 1, leaseMs: 30_000,
        })!;
        const edition = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
        stageBookUpgrade(repo, { bookId: book.id, media: "ebook", candidateId: edition.id, parts: 2,
          baseline: null, preflight: null, selection: { jobId: parent.id, offers: parts.map(p => releaseOfferFromResult(p).key) } });
        const jobs: number[] = [];
        for (const [index, part] of parts.entries()) {
          const result = await runSnatch(repo, settings, {
            ...part, bookId: book.id, manifestationId: edition.id, sequenceInManifestation: index,
          }, { automatic: true, requiresDemand: true, bookTorrentClient: client,
            registration: { previousJobId: parent.id, restore: () => undefined, pin() {}, bound() {} } });
          jobs.push(result.jobId!);
        }
        repo.operations.advance(claim, () => ({ to: "done" }));
        return { edition, jobs };
      }
      const tick = operationDispatcher({ repo, getSettings: () => settings, bookTorrentClient: client,
        downloadNetworkAvailable: async () => true, onLog() {} });
      const old = await legacyHandoff();
      expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
      for (const job of old.jobs) {
        expect(await tick()).toBe(true);
        expect(repo.getJobStatus(job)).toBe("cancelled");
      }
      const current = await legacyHandoff();
      expect(current.edition.id).not.toBe(old.edition.id);
      expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
      expect(await tick()).toBe(true);
      expect(current.jobs.map(id => repo.getJobStatus(id))).toEqual(["cancelled", "queued"]);
      const releases = current.jobs.map(id => repo.getJob(id)!.release_id!);
      expect(releases).toEqual(old.jobs.map(id => repo.getJob(id)!.release_id!));

      legacyWriterCommands(f.db);
      f.db.transaction(() => importParts(f.db))();
      initializeApplication(f.db);
      const restarted = new BooksRepo(f.db);
      restarted.catalog.recordRequest(book.id, reader.id);
      triggerAutoAcquire(restarted, book.id, ["ebook"]);
      const active = restarted.bookReservations(book.id, ["ebook"])!.map(row => restarted.getJob(row.job)!);
      expect(active.map(job => job.release_id).sort()).toEqual([...releases].sort());
      expect(active.map(job => restarted.acquisitionParts!.destination(job)?.manifestationId))
        .toEqual([current.edition.id, current.edition.id]);
      expect(client.adds).toHaveLength(2);
    } finally { await f.close(); }
  });

  function upgradeMultipart(f: Awaited<ReturnType<typeof fixture>>) {
    legacyWriterCommands(f.db);
    f.db.exec(`DROP TABLE lifecycle_source_pairs; DROP TABLE lifecycle_writer_destinations;
      DROP TABLE lifecycle_test_demands; UPDATE lifecycle_installation SET revision=31`);
    upgradeInstallation(f.db);
    initializeApplication(f.db);
  }

  async function withdrawnSibling(f: Awaited<ReturnType<typeof fixture>>, mediaType: "audio" | "ebook") {
    const { repo, book, client, settings } = f;
    const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "one", username: "one" });
    repo.catalog.recordRequest(book.id, reader.id);
    const extension = mediaType === "audio" ? "mp3" : "pdf";
    const group = await runSnatchGroup(repo, settings, {
      bookId: book.id, mediaType, manifestation: { label: null, editionNote: null },
      parts: [1, 2].map(i => ({
        provider: "fixture", title: book.title, url: `https://fixture.invalid/part-${i}.${extension}`,
      })),
    }, { automatic: true, requiresDemand: true, bookTorrentClient: client });
    const tick = operationDispatcher({ repo, getSettings: () => settings, bookTorrentClient: client });
    expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
    expect(await tick()).toBe(true);
    const stopped = group.results.find(part => repo.getJobStatus(part.jobId!) === "cancelled")!;
    const live = group.results.find(part => repo.getJobStatus(part.jobId!) === "queued")!;
    expect(repo.bookReleases.get(stopped.release.id)?.status).toBe("failed");
    expect(repo.bookReservations(book.id, [mediaType])!.map(row => row.job)).toEqual([live.jobId!]);
    return { stopped, live, reader };
  }

  for (const media of ["audio", "ebook"] as const) {
    test(`returning ${media} demand rejoins both pre-migration multipart jobs`, async () => {
      const f = await fixture();
      try {
        const { stopped, live, reader } = await withdrawnSibling(f, media);
        upgradeMultipart(f);
        const repo = new BooksRepo(f.db);
        repo.catalog.recordRequest(f.book.id, reader.id);
        expect(triggerAutoAcquire(repo, f.book.id, [media])).toBe(live.jobId!);
        expect(repo.getJobStatus(stopped.jobId!)).toBe("queued");
        expect(repo.bookReleases.get(stopped.release.id)?.status).toBe("snatched");
        expect(repo.bookReservations(f.book.id, [media])!.map(row => row.job).sort())
          .toEqual([stopped.jobId!, live.jobId!].sort());
        expect(repo.listJobsByType("download")).toHaveLength(2);
        expect(repo.listJobsByType("acquire")).toHaveLength(0);
        expect(f.client.adds).toHaveLength(2);
      } finally { await f.close(); }
    });

    test(`returning ${media} demand rejects a cancelled writer redirected to another edition`, async () => {
      const f = await fixture();
      try {
        const { stopped, reader } = await withdrawnSibling(f, media);
        const { repo, book, client } = f;
        const other = repo.assets.addManifestation({ bookId: book.id, kind: media, label: "Other" });
        expect(f.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.manifestationId',?) WHERE id=?",
          [other.id, stopped.jobId!]).changes).toBe(1);
        repo.catalog.recordRequest(book.id, reader.id);
        const snapshot = () => ({
          downloads: repo.listJobsByType("download"), searches: repo.listJobsByType("acquire"),
          execution: repo.getJobExecution(stopped.jobId!), release: repo.bookReleases.get(stopped.release.id),
          reservations: repo.bookReservations(book.id, [media]),
          adds: [...client.adds], resumes: [...client.resumes], controls: [...client.controls],
        });
        const before = snapshot();
        expect(() => triggerAutoAcquire(repo, book.id, [media])).toThrow();
        expect(snapshot()).toEqual(before);
      } finally { await f.close(); }
    });
  }

  for (const scenario of ["explicit","checking","unknown","retry","multipart","multipart-manual"] as const)
    test("handoff withdrawal: " + scenario, async () => {
      const f = await fixture();
      try {
        const {repo,client,book} = f;
        const reader = repo.identity.upsertUser({provider:"local",providerUserId:"one",username:"one"});
        repo.catalog.recordRequest(book.id,reader.id);
        const parts = (scenario.startsWith("multipart") ? [1,2] : [1]).map(i => ({
          provider:"fixture",title:"Red Rising",url:"https://fixture.invalid/part-" + i + ".mp3",
        }));
        const group = await runSnatchGroup(repo,f.settings,{
          bookId:book.id,mediaType:"audio",manifestation:{label:null,editionNote:null},parts,
        },{automatic:true,requiresDemand:true,bookTorrentClient:client});
        const first = group.results[0]!;
        expect(repo.jobAuthority(repo.getJob(first.jobId!)!)).toBe("request");
        expect(JSON.parse(repo.getJob(first.jobId!)!.payload_json!)).not.toHaveProperty("requiresDemand");
        const hash = first.release.info_hash;
        const tick = () => operationDispatcher({repo:new BooksRepo(f.db),getSettings:()=>f.settings,bookTorrentClient:client})();
        for (let i=0;i<parts.length;i++) expect(await tick()).toBe(true);
        if (scenario === "checking") client.records.get(hash)!.snapshot.state = "checking";
        if (scenario === "unknown") {
          f.db.exec("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('other','test','open','now')");
          f.db.exec("INSERT INTO lifecycle_acquisition_transfers SELECT 'other',id FROM lifecycle_transfers");
        }
        if (scenario === "explicit" || scenario === "multipart-manual") {
          expect((await f.snatch(parts[0])).jobId).toBe(first.jobId);
          const child = repo.getJob(first.jobId!)!;
          expect(repo.jobAuthority(child)).toBe("both");
          // A stale pre-conversion payload cannot revoke an explicit grant.
          f.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.requiresDemand',json('true')) WHERE id=?",[child.id]);
        }
        const owner = () => repo.operations.get(repo.getJobExecution(first.jobId!)!.run_id);
        const before = owner();
        repo.catalog.withdrawRequest(book.id,reader.id);
        if (scenario !== "explicit") expect(await tick()).toBe(true);
        if (scenario === "explicit" || scenario === "multipart-manual") {
          expect(owner()).toEqual(before);
          expect(repo.operations.signalTransfers("torrent:" + hash)).toBe(1);
          expect(await tick()).toBe(true);
          expect(repo.getJobStatus(first.jobId!)).toBe("queued");
        }
        if (scenario === "explicit") {
          expect(client.controls).toEqual([]);
          return;
        }
        const cancelled = group.results.filter(part => repo.getJobStatus(part.jobId!)==="cancelled");
        expect(cancelled).toHaveLength(1);
        const stopped = cancelled[0]!;
        expect(client.controls).toEqual([]);
        if (scenario === "retry") {
          repo.retryJob(first.jobId!);
          expect(await tick()).toBe(true);
          expect(repo.getJobStatus(first.jobId!)).toBe("cancelled");
        }
        if (scenario.startsWith("multipart")) {
          repo.catalog.recordRequest(book.id,reader.id);
          triggerAutoAcquire(repo,book.id,["audio"]);
          expect(repo.getJobStatus(stopped.jobId!)).toBe("queued");
          expect(await tick()).toBe(true);
          expect(client.resumes.filter(h => h===stopped.release.info_hash)).toHaveLength(1);
          expect(client.controls).toEqual([]);
          expect(client.adds).toHaveLength(2);
          expect(repo.listJobsByType("download")).toHaveLength(2);
        }
      } finally { await f.close(); }
    });

  for (const sibling of ["manual","automatic","lost"] as const) test(`withdrawing a bundle protects a sibling: ${sibling}`, async () => {
    const explicit = sibling !== "automatic";
    const f = await fixture();
    try {
      const { repo, book, client } = f;
      const url = "https://fixture.invalid/both";
      f.torrents.set(url, bencode.encode({info:{name:"Bundle", "piece length":16384,
        pieces:Buffer.alloc(20),files:["Book.mp3","Book.pdf"].map(name => ({length:10,path:[name]}))}}));
      const reader = repo.identity.upsertUser({provider:"local",providerUserId:"one",username:"one"});
      repo.catalog.recordRequest(book.id,reader.id);
      const automatic = (mediaType: "audio" | "ebook") => runSnatch(repo,f.settings,
        { bookId:book.id,provider:"fixture",title:book.title,mediaType,url },
        { automatic:true,requiresDemand:true,bookTorrentClient:client });
      const a = await automatic("audio");
      const b = explicit ? await f.snatch({url,mediaType:"ebook"}) : await automatic("ebook");
      const tick = operationDispatcher({repo:new BooksRepo(f.db),getSettings:()=>f.settings,bookTorrentClient:client});
      for (let i=0;i<2;i++) expect(await tick()).toBe(true);
      expect(client.resumes).toEqual([a.release.info_hash]);
      if (sibling === "lost") {
        expect(f.db.run("DELETE FROM lifecycle_acquisition_transfers WHERE acquisition_id=?",["book:"+b.release.id]).changes).toBe(1);
        repo.catalog.withdrawRequest(book.id,reader.id);
        expect(await tick()).toBe(true);
        expect(repo.getJobStatus(a.jobId!)).toBe("cancelled");
        expect(client.controls).toEqual([]);
        return;
      }
      const owner = () => repo.operations.get(repo.getJobExecution(b.jobId!)!.run_id);
      const before = owner();
      repo.catalog.withdrawRequest(book.id,reader.id);
      expect(await tick()).toBe(true);
      if (explicit) expect(owner()).toEqual(before);
      else expect(await tick()).toBe(true);
      expect(repo.getJobStatus(a.jobId!)).toBe("cancelled");
      expect(repo.getJobStatus(b.jobId!)).toBe(explicit ? "queued" : "cancelled");
      expect(client.controls).toEqual([]);
      expect(repo.bookTorrents.get(a.release.info_hash)?.releaseIds).toHaveLength(2);
    } finally { await f.close(); }
  });

  for (const concurrent of [false,true]) test(`two formats share one registration and retain independent jobs (concurrent: ${concurrent})`, async () => {
    const f = await fixture();
    try {
      const { repo, book, client } = f;
      const url = "https://fixture.invalid/both";
      f.torrents.set(url, bencode.encode({info:{name:"Bundle", "piece length":16384,
        pieces:Buffer.alloc(20),files:["Book.mp3","Book.pdf"].map(name => ({length:10,path:[name]}))}}));
      const readers = ["one","two"].map(username => repo.identity.upsertUser({provider:"local",providerUserId:username,username}));
      for (const reader of readers) repo.catalog.recordRequest(book.id,reader.id);
      let adds = 0;
      client.beforeAdd = () => { adds++; };
      const audio = f.snatch({url,mediaType:"audio"});
      if (!concurrent) {
        const {release} = await audio;
        const location = client.records.get(release.info_hash)!.snapshot.location;
        location.relativePath = "unrelated";
        await expect(f.snatch({url,mediaType:"ebook"})).rejects.toThrow("changed identity or layout");
        expect(repo.listJobsByType("download")).toHaveLength(1);
        location.relativePath = release.info_hash;
      }
      const [a,b] = await Promise.all([audio,f.snatch({url,mediaType:"ebook"})]);
      const hash = a.release.info_hash;
      expect(b.release.info_hash).toBe(hash);
      expect(b.release.id).not.toBe(a.release.id);
      expect(adds).toBe(1);
      expect(client.resumes).toEqual([]);
      expect(repo.listJobsByType("download")).toHaveLength(2);
      const releases = [a.release.id,b.release.id].sort((x,y)=>x-y);
      expect(repo.bookTorrents.get(hash)?.releaseIds).toEqual(releases);
      expect(repo.readStewardshipInventory({source:"all",offset:0,limit:10}).total).toBe(1);
      const rows = repo.transferMetrics.inventory();
      expect(rows).toHaveLength(1);
      expect(repo.transferMetrics.contents(rows[0]!).map(item => item.media)).toEqual(["audio","ebook"]);
      expect(repo.catalog.withdrawRequest(book.id, readers[0]!.id)).toBe(true);
      const tick = operationDispatcher({repo:new BooksRepo(f.db),getSettings:()=>f.settings,
        bookTorrentClient:client,onLog() {}});
      // Each observer subscribes before reading the client.
      for (let i=0; i<2; i++) expect(await tick()).toBe(true);
      expect(client.resumes).toEqual([hash]);
      for (const {release} of [a,b]) {
        expect((await f.snatch({url,mediaType:release.media_type})).release.id).toBe(release.id);
        expect(repo.crossSeed.owns({media:release.media_type,targetId:book.id},client.id,hash)).toBe(true);
        expect((await bookDownloadClient(repo,client,release.id).inspect(hash)).state).toBe("downloading");
      }
      await expect(bookDownloadClient(repo,client,9999).inspect(hash)).rejects.toThrow("binding");
      const record = client.records.get(hash)!;
      for (const file of record.files) {
        await fs.mkdir(path.dirname(file.path), {recursive:true});
        await fs.writeFile(file.path, "0123456789");
      }
      Object.assign(record.snapshot,{complete:true,state:"seeding",bytesDone:20});
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='download'");
      for (let i=0; i<6 && releases.some(id=>repo.bookReleases.get(id)?.status!=="imported"); i++)
        expect(await tick()).toBe(true);
      expect(releases.map(id=>repo.bookReleases.get(id)?.status)).toEqual(["imported","imported"]);
      expect(repo.assets.listAssetsByBook(book.id).map(row=>[row.source_release_id,row.mime])
        .sort()).toEqual([[a.release.id,"audio/mpeg"],[b.release.id,"application/pdf"]].sort());
      expect(f.db.query("SELECT COUNT(DISTINCT version_id),COUNT(DISTINCT transfer_id) FROM lifecycle_version_transfers").values())
        .toEqual([[2,1]]);
      const active = () => f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values();
      expect(active()).toEqual([["audio:"+book.id],["ebook:"+book.id]]);
      const failed = concurrent ? a.release : b.release;
      const retained = concurrent ? b.release : a.release;
      repo.bookReleases.setStatus(failed.id,"failed","wrong edition");
      expect(active()).toEqual([[retained.media_type+":"+book.id]]);
      expect(repo.bookReleases.get(retained.id)?.status).toBe("imported");
      expect(client.controls).toEqual([]);
      expect(adds).toBe(1);
      expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    } finally { await f.close(); }
  });

  test("concurrent consumers recover an unacknowledged registration without a second add", async () => {
    const f = await fixture();
    try {
      const url = "https://fixture.invalid/race";
      f.torrents.set(url,bencode.encode({info:{name:"Bundle", "piece length":16384,
        pieces:Buffer.alloc(20),files:["Book.mp3","Book.pdf"].map(name => ({length:10,path:[name]}))}}));
      let adds = 0;
      f.client.beforeAdd = () => { adds++; };
      f.client.failAddReplyOnce = true;
      const results = await Promise.allSettled([f.snatch({url}),f.snatch({url,mediaType:"ebook"})]);
      expect(results.filter(r=>r.status==="rejected")).toHaveLength(1);
      await f.snatch({url,mediaType:results[0]!.status==="rejected" ? "audio" : "ebook"});
      expect(f.repo.listJobsByType("download")).toHaveLength(2);
      expect(adds).toBe(1);
    } finally { await f.close(); }
  });

  test("an ebook can join a sealed bundle, never a seed-only download still missing pieces", async () => {
    const f = await fixture();
    try {
      const {client,repo} = f;
      Object.assign(client.capabilities,{canonicalDownloads:true});
      let seals = 0;
      Object.assign(client,{sealDownload:async () => { seals++; record.snapshot.seedOnly = true; }});
      const url = "https://fixture.invalid/sealed";
      f.torrents.set(url,bencode.encode({info:{name:"Bundle", "piece length":16384,
        pieces:Buffer.alloc(20),files:["Book.mp3","Book.pdf"].map(name => ({length:10,path:[name]}))}}));
      const first = await f.snatch({url});
      const hash = first.release.info_hash;
      const record = client.records.get(hash)!;
      for (const file of record.files) await fs.writeFile(file.path,"0123456789");
      record.snapshot.seedOnly = true;
      await expect(f.snatch({url,mediaType:"ebook"})).rejects.toThrow();
      Object.assign(record.snapshot,{complete:true,state:"seeding",bytesDone:20});
      await expect(f.snatch({url,mediaType:"ebook"})).rejects.toThrow();
      record.snapshot.seedOnly = false;
      const tick = operationDispatcher({repo,getSettings:()=>f.settings,bookTorrentClient:client,onLog() {}});
      for (let i=0; i<4 && repo.bookReleases.get(first.release.id)?.status!=="imported"; i++) expect(await tick()).toBe(true);
      expect(repo.bookReleases.get(first.release.id)?.status).toBe("imported");
      const second = await f.snatch({url,mediaType:"ebook"});
      for (let i=0; i<4 && repo.bookReleases.get(second.release.id)?.status!=="imported"; i++) expect(await tick()).toBe(true);
      expect(repo.bookReleases.get(second.release.id)?.status).toBe("imported");
      expect(seals).toBe(1);
      expect(client.resumes).toEqual([]);
      expect(client.controls).toEqual([]);
    } finally { await f.close(); }
  });

  test("registration and admission cleanup roll back together", async () => {
    const f = await fixture("transmission:"+crypto.randomUUID());
    try {
      f.db.exec(`CREATE TRIGGER interrupt BEFORE UPDATE ON app_state
        WHEN new.key GLOB 'torrent-retirement:admission:v1:*' AND json_array_length(new.value_json,'$.users')=0
        BEGIN SELECT RAISE(ABORT,'admission interrupted'); END`);
      await expect(f.snatch()).rejects.toThrow("admission interrupted");
      expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(0);
      expect(f.repo.listJobsByType("download")).toHaveLength(0);
      f.db.exec("DROP TRIGGER interrupt");
      await f.snatch();
      expect(f.repo.listJobsByType("download")).toHaveLength(1);
      expect(f.db.query(`SELECT json_array_length(value_json,'$.users') FROM app_state
        WHERE key GLOB 'torrent-retirement:admission:v1:*'`).values()).toEqual([[0]]);
    } finally { await f.close(); }
  });

  test("a matching hash alone does not prove the other format is present", async () => {
    const f = await fixture();
    try {
      const {release} = await f.snatch();
      await expect(f.snatch({mediaType:"ebook"})).rejects.toThrow("format");
      expect(f.repo.bookTorrents.get(release.info_hash)?.releaseIds).toEqual([release.id]);
      expect(f.repo.listJobsByType("download")).toHaveLength(1);
    } finally { await f.close(); }
  });

  for (const prior of [31,32,33,null]) test(`book writers cannot lose their source and become standalone imports (${prior ?? "current"})`, async () => {
    const f = await fixture();
    try {
      const {db,repo} = f;
      const {release,jobId} = await f.snatch();
      const report = (releaseId:number) => repo.createJob({type:"import",bookId:f.book.id,releaseId,payload:{userReportedIssue:true}});
      const writers = [repo.getJob(jobId!)!,report(release.id)];
      const parts = repo.acquisitionParts!;
      for (const job of writers) expect(parts.requireDestination(job).infoHash).toBe(release.info_hash);
      if (prior != null) {
        if (prior === 31) db.exec("DROP TABLE lifecycle_writer_destinations");
        db.exec("DROP TABLE lifecycle_source_pairs; DELETE FROM lifecycle_transfer_custody WHERE work_id GLOB 'book:*'");
        db.exec("DROP TABLE lifecycle_test_demands");
        db.run("UPDATE lifecycle_installation SET revision=?",[prior]);
        upgradeInstallation(db);
      } else {
        db.run("DELETE FROM lifecycle_source_pairs WHERE acquisition_id=?",["book:"+release.id]);
      }
      for (const job of writers) expect(()=>parts.requireDestination(job)).toThrow("writer destination");
      expect(()=>report(release.id)).toThrow("writer destination");
      const local = repo.bookReleases.create({
        bookId:f.book.id,provider:"fixture",providerGuid:"local",title:"Red Rising",mediaType:"audio",
        infoHash:infoHashFromTorrentBytes(makeTorrentBytes("local")),sizeBytes:100,url:"https://fixture.invalid/local",status:"imported",
      });
      expect(parts.requireDestination(report(local.id)).userReportedIssue).toBe(true);
    } finally { await f.close(); }
  });

  test("shared installation upgrade keeps a queued registration and rolls back atomically", async () => {
    const f = await fixture();
    try {
      const {db,repo} = f;
      const {release,jobId} = await f.snatch();
      const before = repo.bookTorrents.get(release.info_hash);
      db.exec(`DROP TABLE lifecycle_source_pairs; DROP TABLE lifecycle_writer_destinations;
        DROP TABLE lifecycle_test_demands; UPDATE lifecycle_installation SET revision=31;
        CREATE TRIGGER interrupt BEFORE UPDATE ON lifecycle_installation BEGIN SELECT RAISE(ABORT,'interrupted upgrade'); END;`);
      expect(()=>upgradeInstallation(db)).toThrow("interrupted upgrade");
      expect(db.query("SELECT acquisition_id FROM lifecycle_acquisition_transfers").values()).toEqual([["book:" + release.id]]);
      const destinations = () => db.query("SELECT name FROM sqlite_schema WHERE name='lifecycle_writer_destinations'").values();
      expect(destinations()).toEqual([]);
      expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[31]]);
      db.exec("DROP TRIGGER interrupt");
      upgradeInstallation(db);
      expect(repo.bookTorrents.get(release.info_hash)).toEqual(before);
      expect(repo.getJobStatus(jobId!)).toBe("queued");
      expect(destinations()).toEqual([["lifecycle_writer_destinations"]]);
      expect(db.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
      expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    } finally { await f.close(); }
  });

  test("rejects magnets before contacting a torrent client", async () => {
    const f = await fixture();
    try {
      await expect(f.snatch({ url: "magnet:?xt=urn:btih:" + "a".repeat(40) })).rejects.toThrow("Magnet URLs");
      expect(f.client.adds).toHaveLength(0);
      expect(f.requests()).toBe(0);
    } finally { await f.close(); }
  });

  test("new books reserve private Transmission ownership before adding, then attach the release", async () => {
    const f = await fixture();
    try {
      f.client.beforeAdd = hash => {
        expect(f.repo.bookTorrents.get(hash)).toMatchObject({
          book_id: f.book.id, backend: "transmission", client_id: f.client.id, releaseIds: [],
          root_path: path.join(f.settings.libraryRoot, ".podible", "downloads"), relative_path: hash,
        });
        expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(0);
      };
      const result = await f.snatch();
      expect(result.idempotent).toBe(false);
      expect(f.client.adds).toEqual([result.release.info_hash]);
      expect(f.client.resumes).toEqual([]);
      expect(f.repo.bookTorrents.get(result.release.info_hash)?.releaseIds).toEqual([result.release.id]);
      const tick = operationDispatcher({repo:f.repo,getSettings:()=>f.settings,bookTorrentClient:f.client,onLog() {}});
      f.client.failResumeOnce = true;
      await expect(tick()).rejects.toThrow("Lost resume acknowledgment");
      expect(f.repo.listJobsByType("download")).toHaveLength(1);
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='download'");
      expect(await tick()).toBe(true);
      expect(f.client.resumes).toEqual([result.release.info_hash]);
      expect(f.client.adds).toEqual([result.release.info_hash]);
      expect(f.requests()).toBe(1);
    } finally { await f.close(); }
  });

  test("uses cached metainfo initially but verifies GUID collisions before hash deduplication", async () => {
    const f = await fixture();
    try {
      const url = "https://fixture.invalid/cached.mp3";
      f.repo.registrationCache.put({
        key: torrentCacheKeyFor({ provider: "fixture", providerGuid: "cached", url }),
        provider: "fixture", providerGuid: "cached", url, torrentBytes: makeTorrentBytes("cached.mp3"),
      });
      const hash = infoHashFromTorrentBytes(makeTorrentBytes("cached.mp3"));
      const first = await f.snatch({ url, providerGuid: "cached", infoHash: hash });
      const second = await f.snatch({ url, providerGuid: "cached", infoHash: hash });
      expect(first.idempotent).toBe(false);
      expect(second.idempotent).toBe(true);
      expect(second.release.id).toBe(first.release.id);
      expect(f.requests()).toBe(1);
      expect(f.client.adds).toHaveLength(1);
    } finally { await f.close(); }
  });

  test("reconciles an external add before a lost acknowledgment without creating another torrent", async () => {
    const f = await fixture();
    try {
      let attempts = 0;
      f.client.beforeAdd = () => { attempts++; };
      f.client.failAddReplyOnce = true;
      await expect(f.snatch()).rejects.toThrow("Lost add acknowledgment");
      expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(0);
      const hash = f.client.adds[0]!;
      expect(f.repo.bookTorrents.get(hash)?.releaseIds).toEqual([]);
      const result = await f.snatch();
      expect(attempts).toBe(1);
      expect(f.client.adds).toHaveLength(1);
      expect(f.repo.bookTorrents.get(hash)?.releaseIds).toEqual([result.release.id]);
      expect(f.repo.listJobsByType("download")).toHaveLength(1);
    } finally { await f.close(); }
  });

  test("reused GUID with a new known hash creates a new release and preserves the old seeding torrent", async () => {
    const f = await fixture();
    try {
      const url = "https://fixture.invalid/reused";
      f.torrents.set(url, makeTorrentBytes("old.mp3"));
      const first = await f.snatch({ providerGuid: "reused", url });
      const oldRecord = f.client.records.get(first.release.info_hash)!;
      oldRecord.snapshot.state = "seeding";
      const replacement = makeTorrentBytes("new.mp3");
      const hash = infoHashFromTorrentBytes(replacement);
      f.torrents.set(url, replacement);
      const second = await f.snatch({ providerGuid: "reused", infoHash: hash, url });
      expect(second.idempotent).toBe(false);
      expect(second.release.info_hash).toBe(hash);
      expect(second.release.id).not.toBe(first.release.id);
      expect(f.repo.bookReleases.byProviderGuid("fixture", "reused")?.id).toBe(second.release.id);
      expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(2);
      expect(f.client.adds).toHaveLength(2);
      expect(oldRecord.snapshot.state).toBe("seeding");
      expect(f.client.controls).toHaveLength(0);
      expect(f.requests()).toBe(2);
      initializeApplication(f.db);
      expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(2);
    } finally { await f.close(); }
  });

  test("reused GUID with unknown hash refetches a changed torrent at the same URL", async () => {
    const f = await fixture();
    try {
      const url = "https://fixture.invalid/reused-unknown";
      f.torrents.set(url, makeTorrentBytes("first.mp3"));
      const first = await f.snatch({ providerGuid: "unknown-hash", url });
      f.torrents.set(url, makeTorrentBytes("second.mp3"));
      const second = await f.snatch({ providerGuid: "unknown-hash", infoHash: null, url });
      expect(second.idempotent).toBe(false);
      expect(second.release.info_hash).not.toBe(first.release.info_hash);
      expect(f.client.adds).toHaveLength(2);
      expect(f.requests()).toBe(2);
    } finally { await f.close(); }
  });

  test("unknown-hash snatch refreshes stale agent-inspection cache before any release exists", async () => {
    const f = await fixture();
    try {
      const url = "https://fixture.invalid/inspected";
      f.repo.registrationCache.put({ key: torrentCacheKeyFor({ provider: "fixture", providerGuid: "inspected", url }),
        provider: "fixture", providerGuid: "inspected", url,
        infoHash: infoHashFromTorrentBytes(makeTorrentBytes("stale.mp3")), torrentBytes: makeTorrentBytes("stale.mp3"),
      });
      f.db.query("UPDATE torrent_cache SET updated_at=? WHERE provider_guid=?").run("2020-01-01T00:00:00.000Z", "inspected");
      const current = makeTorrentBytes("current.mp3");
      f.torrents.set(url, current);
      const result = await f.snatch({ providerGuid: "inspected", url, infoHash: null });
      expect(result.release.info_hash).toBe(infoHashFromTorrentBytes(current));
      expect(f.client.adds).toEqual([result.release.info_hash]);
      expect(f.requests()).toBe(1);
    } finally { await f.close(); }
  });

  test("an unverified old hash claim cannot hide changed metainfo behind an existing release", async () => {
    const f = await fixture();
    try {
      const url = "https://fixture.invalid/stale-claim";
      f.torrents.set(url, makeTorrentBytes("first.mp3"));
      const first = await f.snatch({ providerGuid: "stale", url });
      const replacement = makeTorrentBytes("replacement.mp3");
      f.torrents.set(url, replacement);
      const second = await f.snatch({ providerGuid: "stale", infoHash: first.release.info_hash, url });
      expect(second.idempotent).toBe(false);
      expect(second.release.info_hash).toBe(infoHashFromTorrentBytes(replacement));
      expect(f.client.adds).toHaveLength(2);
    } finally { await f.close(); }
  });

  test("a new hash claim cannot create a second release when fetched metainfo is unchanged", async () => {
    const f = await fixture();
    try {
      const first = await f.snatch({ providerGuid: "same-content" });
      const second = await f.snatch({ providerGuid: "same-content", infoHash: "a".repeat(40) });
      expect(second.idempotent).toBe(true);
      expect(second.release.id).toBe(first.release.id);
      expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(1);
      expect(f.client.adds).toHaveLength(1);
      expect(f.requests()).toBe(2);
    } finally { await f.close(); }
  });

  test("verified hash ownership cannot be stolen with a reused GUID or forged new hash", async () => {
    const f = await fixture();
    try {
      const first = await f.snatch({ providerGuid: "shared-guid" });
      const other = f.repo.catalog.createBook({ title: "Other book", author: "Other" });
      await expect(f.snatch({ bookId: other.id, providerGuid: "shared-guid", infoHash: "a".repeat(40) }))
        .rejects.toThrow("Infohash already linked to book " + f.book.id);
      expect(f.repo.bookTorrents.get(first.release.info_hash)?.book_id).toBe(f.book.id);
      expect(f.repo.bookReleases.forBook(other.id)).toHaveLength(0);
      expect(f.client.adds).toHaveLength(1);
      expect(f.client.controls).toHaveLength(0);
    } finally { await f.close(); }
  });

  test.each(["empty", "incumbent"])("manual multipart waits for both imports (%s)", async scenario => {
    const f = await fixture();
    try {
      const { repo, book, settings, client } = f;
      const selected = () => repo.assets.editions(book.id).ebook?.manifestation.id;
      async function complete(part: Awaited<ReturnType<typeof runSnatch>>) {
        const record = client.records.get(part.release.info_hash)!;
        await fs.writeFile(record.files[0]!.path, "%PDF-1.4\n%");
        Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: 10 });
        const tick = operationDispatcher({ repo: new BooksRepo(f.db), getSettings: () => settings,
          bookTorrentClient: client, downloadNetworkAvailable: async () => true, onLog() {} });
        repo.operations.signalTransfers("torrent:" + part.release.info_hash);
        for (let i = 0; i < 6 && repo.getJobStatus(part.jobId!) !== "succeeded"; i++)
          expect(await tick()).toBe(true);
        expect(repo.getJobStatus(part.jobId!)).toBe("succeeded");
        expect(repo.bookReleases.get(part.release.id)?.status).toBe("imported");
      }
      if (scenario === "incumbent") {
        await complete(await f.snatch({ mediaType: "ebook", url: "https://fixture.invalid/old.pdf" }));
        expect(selected()).toBeDefined();
      }
      const before = selected();
      const group = await runSnatchGroup(repo, settings, {
        bookId: book.id, mediaType: "ebook", manifestation: { label: "Two volumes", editionNote: null },
        parts: [1, 2].map(i => ({ provider: "fixture", title: "Volume " + i,
          url: "https://fixture.invalid/volume-" + i + ".pdf" })),
      }, { bookTorrentClient: client });
      const id = group.manifestationId!;
      const hold = bookManualSelectionKey(book.id, "ebook");
      const manual = repo.getJsonState<{ releaseTitle: string; selectedAt: string }>(hold);
      expect(manual).toMatchObject({ releaseTitle: "Volume 2" });
      await complete(group.results[0]!);
      expect(selected()).toBe(before);
      expect(repo.assets.getManifestation(id)?.preferred_score).toBe(PENDING_EDITION_SCORE);
      expect(repo.assets.editions(book.id).options.some(row => row.manifestation.id === id)).toBe(false);
      expect(repo.getJsonState(bookUpgradeKey(id))).toMatchObject({ status: "staged", parts: 2 });
      await complete(group.results[1]!);
      expect(selected()).toBe(before ?? id);
      const edition = repo.assets.editions(book.id).options.find(row => row.manifestation.id === id)!;
      expect(edition.manifestation.preferred_score).toBe(scenario === "incumbent" ? -1 : 0);
      expect(edition.containers.map(row => row.source_release_id)).toEqual(group.results.map(part => part.release.id));
      expect(repo.getJsonState<unknown>(hold)).toEqual(manual);
    } finally { await f.close(); }
  });

  test("carries ordered manifestation attachment metadata through group snatches", async () => {
    const f = await fixture();
    try {
      const result = await runSnatchGroup(f.repo, f.settings, {
        bookId: f.book.id, mediaType: "audio",
        manifestation: { label: "GraphicAudio dramatization", editionNote: null, selectionNote: "Both ordered parts." },
        parts: [1, 2].map(part => ({
          provider: "fixture", title: "Red Rising Part " + part,
          url: "https://fixture.invalid/part-" + part + ".mp3",
        })),
      }, { bookTorrentClient: f.client });
      expect(result.results).toHaveLength(2);
      expect(f.client.adds).toHaveLength(2);
      expect(f.repo.assets.getManifestation(result.manifestationId!)?.selection_note).toBe("Both ordered parts.");
      for (const [index, part] of result.results.entries()) {
        const writer = f.repo.getJob(part.jobId!)!;
        expect(f.repo.acquisitionParts!.destination(writer)).toMatchObject({
          manifestationId: result.manifestationId, sequenceInManifestation: index,
        });
      }
    } finally { await f.close(); }
  });

  test("publication rollback leaves a durable intent that reuses the external torrent", async () => {
    const f = await fixture();
    try {
      f.db.exec("CREATE TRIGGER fail_download BEFORE INSERT ON jobs WHEN NEW.type = 'download' BEGIN SELECT RAISE(ABORT, 'fixture publication failure'); END");
      await expect(f.snatch()).rejects.toThrow("fixture publication failure");
      const hash = f.client.adds[0]!;
      expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(0);
      expect(f.repo.assets.listManifestationsByBook(f.book.id)).toHaveLength(0);
      expect(f.repo.bookTorrents.get(hash)?.releaseIds).toEqual([]);
      f.db.exec("DROP TRIGGER fail_download");
      const result = await f.snatch();
      expect(f.repo.bookTorrents.get(hash)?.releaseIds).toEqual([result.release.id]);
      expect(f.client.adds).toHaveLength(1);
      expect(f.repo.listJobsByType("download")).toHaveLength(1);
    } finally { await f.close(); }
  });

  test("preserves legacy rTorrent releases and removes empty redundant group manifestations", async () => {
    const f = await fixture();
    try {
      const release = f.repo.bookReleases.create({
        bookId: f.book.id, provider: "fixture", providerGuid: "legacy", title: "Red Rising", mediaType: "audio",
        infoHash: infoHashFromTorrentBytes(makeTorrentBytes("legacy")), sizeBytes: 100, url: "https://fixture.invalid/legacy", status: "imported",
      });
      const result = await runSnatchGroup(f.repo, f.settings, {
        bookId: f.book.id, mediaType: "audio",
        manifestation: { label: null, editionNote: null, selectionNote: "Existing edition." },
        parts: [{ provider: "fixture", providerGuid: "legacy", title: "Red Rising", url: release.url }],
      }, { bookTorrentClient: f.client });
      expect(result.results[0]?.idempotent).toBe(true);
      expect(result.manifestationId).toBeNull();
      expect(f.repo.bookTorrents.get(release.info_hash)).toBeNull();
      expect(f.repo.assets.listManifestationsByBook(f.book.id)).toHaveLength(0);
      expect(f.client.adds).toHaveLength(0);
      expect(f.requests()).toBe(1);
    } finally { await f.close(); }
  });
});
