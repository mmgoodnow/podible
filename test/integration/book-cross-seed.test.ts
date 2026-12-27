import { activeItems } from "../../src/runtime/persistence/engine-seed-scope";
import { historicalSeed } from "../fixtures/historical-reuse";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import {
  forCrossSeedOffer, forCrossSeedPlan, forJobLockKeys, forQueueCrossSeed,
  forQueueSelectedCrossSeeds, forRememberSelectedCopies, forSelectedCopyOffer, forSettingsRead,
  forStewardshipBindingPage, forTorrentStewardship,
} from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import bencode from "bencode";
import { createHash, randomUUID } from "node:crypto";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { stewardshipBindingPage, TorrentStewardship, verifyStewardshipDirectory } from "../../src/media/torrent-stewardship";
import { adoptBookContent, bookContentRoot } from "../../src/library/book-storage";
import { prepareCanonicalDownload, sealCanonicalDownload, finalizeCanonicalDownloadFile } from "../../src/media/canonical-download";
import { crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { crossSeedPlan } from "../../src/media/cross-seed";
import { queueSelectedCrossSeeds } from "../fixtures/selected-cross-seeds";
import { rememberSelectedCopies, selectedCopyOffer } from "../../src/media/selected-copies";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { materializeReuseLayout } from "../../src/media/reuse-layout";
import { inspectMetainfo } from "../../src/media/metainfo";
import { testWorker, type WorkerHost } from "../fixtures/native-worker";
import { lockSetsConflict } from "@podible/operations/scheduler";
import { jobLockKeys } from "../../src/worker/locks";
import type { DownloadLocation, TorrentClient } from "../../src/media/torrent-client";

async function fixture(media: "audio" | "ebook", withRelease = false) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "book-reuse-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(db), settings = repo.settings.ensureSettings();
  settings.libraryRoot = path.join(root, "library"); repo.settings.updateSettings(settings);
  const book = repo.catalog.createBook({ title: "Reusable book", author: "Writer" });
  const source = path.join(root, media === "audio" ? "original.mp3" : "original.epub");
  await fs.writeFile(source, "abcdefgh");
  const canonical = await adoptBookContent(settings.libraryRoot, source);
  const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: media });
  const release = withRelease ? repo.bookReleases.create({ bookId: book.id, mediaType: media, provider: "Original",
    title: book.title, infoHash: "1".repeat(40), url: "https://fixture.invalid/original" }) : undefined;
  const asset = repo.assets.addAsset({ bookId: book.id, manifestationId: manifestation.id, sourceReleaseId: release?.id,
    kind: "single", mime: media === "audio" ? "audio/mpeg" : "application/epub+zip",
    totalSize: 8, files: [{ path: canonical, sourcePath: source, size: 8, start: 0, end: 7, durationMs: 1000 }] });
  const other = repo.assets.addManifestation({ bookId: book.id, kind: media === "audio" ? "ebook" : "audio" });
  repo.assets.addAsset({ bookId: book.id, manifestationId: other.id, kind: "single", mime: "application/octet-stream",
    totalSize: 8, files: [{ path: "/foreign/same-sized-file", size: 8, start: 0, end: 7, durationMs: 0 }] });
  const bytes = Buffer.from("abcdefgh"), name = media === "audio" ? "renamed.mp3" : "renamed.epub";
  const metainfo = new Uint8Array(bencode.encode({ info: { name, length: 8, "piece length": 4,
    pieces: Buffer.concat([createHash("sha1").update(bytes.subarray(0, 4)).digest(), createHash("sha1").update(bytes.subarray(4)).digest()]) } }));
  const metadata = inspectMetainfo(metainfo), scope = { media, targetId: book.id };
  const result = { mediaType: media, provider: "Other", title: "Reusable book", guid: `copy-${media}`,
    url: "https://fixture.invalid/book-copy", infoHash: metadata.infoHash, sizeBytes: 8, seeders: 1, leechers: 0, raw: {} };
  const feed = repo.releaseInbox.ensureFeed(`book-${media}`, "Other", media, new Date().toISOString());
  const [releaseId] = repo.releaseInbox.ingest(feed.id, [result], new Date().toISOString());
  const command = crossSeedCommandSchema.parse({ operationId: randomUUID(), scope, releaseId });
  const downloadRoot = path.join(settings.libraryRoot, ".podible", "downloads");
  let location: DownloadLocation, running = false, checking = 0, complete = false, seedOnly = false, adds = 0, resumes = 0;
  const client: TorrentClient = {
    id: `transmission:${randomUUID()}`,
    capabilities: { pausedAdd: true, recheck: true, derivedLayouts: true, metainfoVersions: [1], readOnlySeeding: true, optimisticSeeding: true },
    async ensureAdded(input) { adds++; location = input.location; seedOnly = Boolean(input.seedOnly); complete = true; return { clientId: this.id, nativeId: metadata.infoHash }; },
    async inspect(ref) { return { ref, location, complete, sizeBytes: 8, bytesDone: complete ? 8 : 0,
      state: checking-- > 0 ? "checking" : running ? "seeding" : "inactive", seedOnly,
      message: null, observedAt: new Date().toISOString(), downloadBytesPerSecond: 0 }; },
    async files() { return [{ index: 0, path: path.join(downloadRoot, location.relativePath, name) }]; },
    async recheck() { throw new Error("Optimistic book reuse must not request a bulk hash scan"); },
    async resume() { throw new Error("Shared book bytes must never use writable resume"); },
    async resumeSeedOnly() { expect(seedOnly).toBe(true); resumes++; running = true; },
    async quiesce() { running = false; }, async removeRecord() { throw new Error("No removal"); },
  };
  const ctx: WorkerHost = { db: repo.db, getSettings: () => settings, crossSeedAdapters: {
    client: () => client, fetchMetainfo: async () => metainfo, pollMs: 1, maxPolls: 20,
    materialize: async input => input.capabilities.cow === "clone-force"
      ? { status: "unsupported", reason: "Fixture has no CoW" } : materializeReuseLayout(input),
  } };
  return { root, db, repo, settings, book, scope, asset, manifestation, canonical, source, metainfo, metadata, command, result, ctx, client,
    counts: () => ({ adds, resumes }), close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

for (const media of ["audio", "ebook"] as const) test(`${media} cross-seed excludes the defective contribution, not the entire edition`, async () => {
  const f = await fixture(media, true);
  try {
    const release = f.repo.bookReleases.forBook(f.book.id)[0]!;
    const rootPath = path.join(f.settings.libraryRoot, ".podible", "downloads");
    await fs.mkdir(rootPath, { recursive: true });
    f.repo.bookTorrents.reserve({ bookId: f.book.id, infoHash: release.info_hash, clientId: f.client.id, rootPath, rootToken: randomUUID(),
      layout: [{ path: path.basename(f.source), size: f.asset.total_size }] });
    f.repo.bookTorrents.attach(release.info_hash, release.id);
    const torrent = f.repo.reuse.reuseTorrent({ clientId: f.client.id, nativeId: release.info_hash })!;
    const admin = f.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    const plan = () => crossSeedPlan(forCrossSeedPlan(f.repo), f.settings, f.command, f.metainfo);
    expect((await plan()).sources).toHaveLength(1);
    f.repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: torrent.id, reason: "Bad part" }, admin.id);
    expect((await plan()).sources).toEqual([]);
    const file = path.join(f.root, "second.mp3");
    await fs.writeFile(file, "other123");
    const healthy = await adoptBookContent(f.settings.libraryRoot, file);
    f.repo.assets.addAsset({ bookId: f.book.id, manifestationId: f.manifestation.id, kind: "single", mime: "audio/mpeg",
      totalSize: 8, sequenceInManifestation: 1, files: [{ path: healthy, size: 8, start: 0, end: 7, durationMs: 1000 }] });
    expect((await plan()).sources.map(source => source.path)).toEqual([healthy]);
  } finally { await f.close(); }
});

for (const media of ["audio", "ebook"] as const) test(`${media} reuses owned hardlinked book content through the durable shared executor`, async () => {
  const f = await fixture(media);
  try {
    const before = f.repo.assets.getAssetFiles(f.asset.id), manifests = f.repo.assets.listManifestationsByBook(f.book.id);
    expect((await fs.lstat(f.canonical)).nlink).toBe(2);
    expect(f.repo.crossSeed.hasFiles(f.scope)).toBe(true);
    expect(f.repo.crossSeed.files(f.scope, [8])).toEqual([expect.objectContaining({ relative_path: f.canonical, size_bytes: 8 })]);
    const plan = await crossSeedPlan(forCrossSeedPlan(f.repo), f.settings, f.command, f.metainfo);
    expect(plan.sources.map(source => source.path)).toEqual([f.canonical]);
    const receipt = historicalSeed(forQueueCrossSeed(f.repo), f.command);
    const locks = jobLockKeys(forJobLockKeys(f.repo), f.repo.jobs.getJob(receipt.jobId)!);
    expect(locks).toContain(`book:${f.book.id}:media:${media}`);
    expect(lockSetsConflict(new Set(locks), [`book:${f.book.id}:media:${media}`])).toBe(true);
    expect(lockSetsConflict(new Set(locks), [`book:${f.book.id}:media:${media === "audio" ? "ebook" : "audio"}`])).toBe(false);
    const runtime = await testWorker(f.ctx);
    try {
      await runtime.reconcile();
      const end = Date.now() + 5000;
      while (!["failed", "succeeded"].includes(f.repo.jobs.getJob(receipt.jobId)!.status)) {
        if (Date.now() > end) throw new Error("Book reuse timed out");
        await Bun.sleep(10);
      }
      expect(f.repo.jobs.getJob(receipt.jobId)).toMatchObject({ status: "succeeded", error: null });
    } finally { await runtime.stop(); }
    const outcome = f.repo.crossSeed.receipt(f.command.operationId)!.outcome!;
    expect(outcome).toMatchObject({ kind: "seeding", reusedBytes: 8, downloadedBytes: 0 });
    expect(f.counts()).toEqual({ adds: 1, resumes: 1 });
    const record = f.repo.reuse.reuseTorrent({ clientId: f.client.id, nativeId: f.metadata.infoHash })!;
    expect(record.ownership_tag).toBe("Podible Books");
    expect(JSON.parse(record.location_json).rootId).toBe("books");
    const page = stewardshipBindingPage(forStewardshipBindingPage(f.repo), "books", 0, 50, f.client.id);
    expect(page.bindings).toHaveLength(1);
    const binding = page.bindings[0]!;
    expect(binding).toMatchObject({ media: "books", label: "Book cross-seed", hash: f.metadata.infoHash });
    await verifyStewardshipDirectory(forSettingsRead(f.repo), binding);
    const status = new TorrentStewardship(forTorrentStewardship(f.repo), { connection: { clientId: f.client.id,
      async get() { throw new Error("Status must not poll Transmission"); } } });
    expect(status.status({ view: "attention" }).items).toMatchObject([{ key: binding.key, retirementAllowed: false }]);
    expect(status.status({ source: "screen" }).sourceRows).toBe(0);
    const linked = (await f.client.files({ clientId: f.client.id, nativeId: f.metadata.infoHash }))[0]!.path;
    expect((await fs.lstat(linked)).isSymbolicLink()).toBe(true);
    expect(await fs.readlink(linked)).toBe(f.canonical);
    expect(await fs.readFile(f.source, "utf8")).toBe("abcdefgh");
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
    expect(f.repo.assets.getAssetFiles(f.asset.id)).toEqual(before);
    expect(f.repo.assets.listManifestationsByBook(f.book.id)).toEqual(manifests);
    expect(historicalSeed(forQueueCrossSeed(f.repo), f.command)).toMatchObject({ jobId: receipt.jobId });
    await fs.unlink(path.join(path.dirname(binding.directory), ".podible-reuse-layout.json"));
    await expect(verifyStewardshipDirectory(forSettingsRead(f.repo), binding)).rejects.toThrow();
  } finally { await f.close(); }
});

for (const media of ["audio", "ebook"] as const) test(`${media} initial canonical UUID objects feed the same cross-seed executor`, async () => {
  const f = await fixture(media);
  try {
    const sourceRoot = path.join(f.root, "initial-view"); await fs.mkdir(sourceRoot);
    const contentRoot = bookContentRoot(f.settings.libraryRoot);
    const initial = bencode.encode({ info: { name: media === "audio" ? "initial.mp3" : "initial.epub", length: 8,
      "piece length": 16384, pieces: createHash("sha1").update("abcdefgh").digest() } });
    const plan = (await prepareCanonicalDownload({ contentRoot, sourceRoot, metainfo: initial, clientId: "original-client", allowCreate: true }))!;
    const file = plan.files[0]!, view = path.join(sourceRoot, file.path), canonical = path.join(contentRoot, file.relativePath!);
    await fs.writeFile(view, "abcdefgh");
    await sealCanonicalDownload(contentRoot, sourceRoot, { id: "original-client", sealDownload: async () => {} } as unknown as TorrentClient,
      { clientId: "original-client", nativeId: plan.infoHash });
    await finalizeCanonicalDownloadFile(contentRoot, sourceRoot, view, 8);
    const assetFile = f.repo.assets.getAssetFiles(f.asset.id)[0]!;
    f.repo.assets.relocateAssetFile(assetFile.id, assetFile.path, canonical);
    f.db.run("UPDATE asset_file_keys SET source_path=? WHERE id=?", [view, assetFile.id]);
    expect((await crossSeedPlan(forCrossSeedPlan(f.repo), f.settings, f.command, f.metainfo)).sources.map(source => source.path)).toEqual([canonical]);
    const receipt = historicalSeed(forQueueCrossSeed(f.repo), f.command);
    const runtime = await testWorker(f.ctx);
    try {
      await runtime.reconcile();
      const deadline = Date.now() + 5000;
      while (!["failed", "succeeded"].includes(f.repo.jobs.getJob(receipt.jobId)!.status)) {
        if (Date.now() > deadline) throw new Error("Initial canonical book reuse timed out");
        await Bun.sleep(10);
      }
      expect(f.repo.jobs.getJob(receipt.jobId)).toMatchObject({ status: "succeeded", error: null });
    } finally { await runtime.stop(); }
    expect(f.repo.crossSeed.receipt(f.command.operationId)!.outcome).toMatchObject({ kind: "seeding", reusedBytes: 8, downloadedBytes: 0 });
    const linked = (await f.client.files({ clientId: f.client.id, nativeId: f.metadata.infoHash }))[0]!.path;
    expect(await fs.readlink(linked)).toBe(canonical);
    expect(await fs.readFile(canonical, "utf8")).toBe("abcdefgh");
    expect((await fs.stat(canonical)).nlink).toBe(1);
  } finally { await f.close(); }
});

test("book inventory rejects foreign paths and missing or changed ownership records without adopting them", async () => {
  const f = await fixture("audio");
  try {
    const file = f.repo.assets.getAssetFiles(f.asset.id)[0]!;
    f.repo.assets.relocateAssetFile(file.id, f.canonical, f.source);
    await expect(crossSeedPlan(forCrossSeedPlan(f.repo), f.settings, f.command, f.metainfo)).rejects.toThrow("registered canonical");
    f.repo.assets.relocateAssetFile(file.id, f.source, f.canonical);
    const marker = path.join(path.dirname(f.canonical), ".podible-file.json"), record = await fs.readFile(marker, "utf8");
    await fs.unlink(marker);
    expect((await crossSeedPlan(forCrossSeedPlan(f.repo), f.settings, f.command, f.metainfo)).sources).toHaveLength(0);
    expect(await fs.lstat(marker).catch(() => null)).toBeNull();
    await fs.writeFile(marker, record);
    await fs.writeFile(f.canonical, "xxxxabcd");
    await expect(crossSeedPlan(forCrossSeedPlan(f.repo), f.settings, f.command, f.metainfo)).rejects.toThrow("identity changed");
    expect(f.counts().adds).toBe(0);
  } finally { await f.close(); }
});

test("book scopes enforce retained media, release association, deletion fencing, source ownership and revision replay", async () => {
  const f = await fixture("ebook");
  try {
    const selected = releaseOfferFromResult({ ...f.result, guid: "original", infoHash: "1".repeat(40) });
    const copy = releaseOfferFromResult(f.result);
    const release = f.repo.bookReleases.create({ bookId: f.book.id, mediaType: "ebook", provider: "Original", title: "Reusable book",
      infoHash: "1".repeat(40), url: "https://fixture.invalid/original" });
    expect(() => rememberSelectedCopies(forRememberSelectedCopies(f.repo), { ...f.scope, media: "audio" }, release.id, selected, [copy])).toThrow("matching-format");
    const group = rememberSelectedCopies(forRememberSelectedCopies(f.repo), f.scope, release.id, selected, [copy]);
    expect(selectedCopyOffer(forSelectedCopyOffer(f.repo), f.scope, group.copies[0]!.id)).toEqual(copy);
    expect(() => selectedCopyOffer(forSelectedCopyOffer(f.repo), { ...f.scope, media: "audio" }, group.copies[0]!.id)).toThrow("another target");
    expect(() => crossSeedOffer(forCrossSeedOffer(f.repo), { ...f.command, scope: { ...f.scope, media: "audio" } })).toThrow("media type");
    const queued = queueSelectedCrossSeeds(forQueueSelectedCrossSeeds(f.repo), f.scope, release.id, selected.key);
    expect(queued).toHaveLength(1);
    expect(queueSelectedCrossSeeds(forQueueSelectedCrossSeeds(f.repo), f.scope, release.id, selected.key)[0]!.jobId).toBe(queued[0]!.jobId);
    const revision = f.repo.crossSeed.contentRevision(f.scope);
    const file = f.repo.assets.getAssetFiles(f.asset.id)[0]!;
    f.repo.assets.relocateAssetFile(file.id, file.path, file.path + ".changed");
    expect(f.repo.crossSeed.contentRevision(f.scope)).not.toBe(revision);
    f.repo.bookTorrents.reserve({ bookId: f.book.id, infoHash: release.info_hash, clientId: f.client.id,
      rootPath: path.join(f.settings.libraryRoot, ".podible", "downloads"), rootToken: randomUUID(),
      layout: [{ path: path.basename(f.source), size: file.size }] });
    f.repo.bookTorrents.attach(release.info_hash, release.id);
    expect(f.repo.crossSeed.owns(f.scope, f.client.id, release.info_hash)).toBe(true);
    expect(f.repo.crossSeed.owns({ ...f.scope, media: "audio" }, f.client.id, release.info_hash)).toBe(false);
    expect(f.repo.catalog.deleteBook(f.book.id)).toBe(true);
    expect(activeItems(f.db,f.scope)).toEqual([]);
  } finally { await f.close(); }
});
