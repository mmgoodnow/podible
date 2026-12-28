import { activeItems } from "../../src/runtime/persistence/engine-seed-scope";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import {
  forCrossSeedOffer, forCrossSeedPlan,
  forQueueSelectedCrossSeeds, forRememberSelectedCopies, forSelectedCopyOffer,
} from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import bencode from "bencode";
import { createHash, randomUUID } from "node:crypto";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { adoptBookContent, bookContentRoot } from "../../src/library/book-storage";
import { prepareCanonicalDownload, sealCanonicalDownload, finalizeCanonicalDownloadFile } from "../../src/media/canonical-download";
import { crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { crossSeedPlan } from "../../src/media/cross-seed";
import { queueSelectedCrossSeeds } from "../fixtures/selected-cross-seeds";
import { rememberSelectedCopies, selectedCopyOffer } from "../../src/media/selected-copies";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { inspectMetainfo } from "../../src/media/metainfo";
import type { TorrentClient } from "../../src/media/torrent-client";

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
  const clientId = "transmission:" + randomUUID();
  return { root, db, repo, settings, book, scope, asset, manifestation, canonical, source, metainfo, command, result, clientId,
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

for (const media of ["audio", "ebook"] as const) test(`${media} cross-seed excludes the defective contribution, not the entire edition`, async () => {
  const f = await fixture(media, true);
  try {
    const release = f.repo.bookReleases.forBook(f.book.id)[0]!;
    const rootPath = path.join(f.settings.libraryRoot, ".podible", "downloads");
    await fs.mkdir(rootPath, { recursive: true });
    f.repo.bookTorrents.reserve({ bookId: f.book.id, infoHash: release.info_hash, clientId: f.clientId, rootPath, rootToken: randomUUID(),
      layout: [{ path: path.basename(f.source), size: f.asset.total_size }] });
    f.repo.bookTorrents.attach(release.info_hash, release.id);
    const torrent = f.repo.reuse.reuseTorrent({ clientId: f.clientId, nativeId: release.info_hash })!;
    const admin = f.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    const plan = () => crossSeedPlan(forCrossSeedPlan(f.repo), f.settings, f.command, f.metainfo);
    expect((await plan()).sources.map(source => source.path)).toEqual([f.canonical]);
    const file = path.join(f.root, media === "audio" ? "second.mp3" : "second.epub");
    await fs.writeFile(file, "other123");
    const healthy = await adoptBookContent(f.settings.libraryRoot, file);
    const second = f.repo.bookReleases.create({bookId:f.book.id,mediaType:media,provider:"Second",
      title:"Healthy contribution",infoHash:"2".repeat(40),url:"https://fixture.invalid/second",status:"imported"});
    f.repo.assets.addAsset({ bookId: f.book.id, manifestationId: f.manifestation.id, kind: "single",
      mime: media === "audio" ? "audio/mpeg" : "application/epub+zip", sourceReleaseId:second.id,
      totalSize: 8, sequenceInManifestation: 1, files: [{ path: healthy, sourcePath:file, size: 8, start: 0, end: 7, durationMs: 1000 }] });
    f.repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: torrent.id, reason: "Bad part" }, admin.id);
    expect((await plan()).sources.map(source => source.path)).toEqual([healthy]);
  } finally { await f.close(); }
});

for (const media of ["audio", "ebook"] as const) test(`${media} identifies hardlinked book content as a reusable source`, async () => {
  const f = await fixture(media);
  try {
    expect((await fs.lstat(f.canonical)).nlink).toBe(2);
    expect(f.repo.crossSeed.hasFiles(f.scope)).toBe(true);
    expect(f.repo.crossSeed.files(f.scope, [8])).toEqual([expect.objectContaining({ relative_path: f.canonical, size_bytes: 8 })]);
    const plan = await crossSeedPlan(forCrossSeedPlan(f.repo), f.settings, f.command, f.metainfo);
    expect(plan.sources.map(source => source.path)).toEqual([f.canonical]);
  } finally { await f.close(); }
});

for (const media of ["audio", "ebook"] as const) test(`${media} recognizes canonical objects after a completed download`, async () => {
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
    expect(f.db.query("SELECT id FROM lifecycle_transfers").all()).toEqual([]);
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
    f.repo.bookTorrents.reserve({ bookId: f.book.id, infoHash: release.info_hash, clientId: f.clientId,
      rootPath: path.join(f.settings.libraryRoot, ".podible", "downloads"), rootToken: randomUUID(),
      layout: [{ path: path.basename(f.source), size: file.size }] });
    f.repo.bookTorrents.attach(release.info_hash, release.id);
    expect(f.repo.crossSeed.owns(f.scope, f.clientId, release.info_hash)).toBe(true);
    expect(f.repo.crossSeed.owns({ ...f.scope, media: "audio" }, f.clientId, release.info_hash)).toBe(false);
    expect(f.repo.catalog.deleteBook(f.book.id)).toBe(true);
    expect(activeItems(f.db,f.scope)).toEqual([]);
  } finally { await f.close(); }
});
