import { forBookViewEntries } from "../fixtures/inputs";
import { publication } from "../fixtures/book-publication";
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { model } from "../fixtures/model";
import JSZip from "jszip";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";

import { openDatabase } from "../../src/db";
import { processImportJob } from "../fixtures/acquisition-plans";
import { tickJob } from "../fixtures/native-worker";
import { defaultSettings } from "@podible/application/settings";
import { ImportSelectionError } from "@podible/books/files";
import { importReleaseFromPath } from "../../src/library/importer";
import { testStores, type TestStores } from "../fixtures/stores";
import { bookViewEntries } from "../../src/library/book-storage";
import * as probe from "../../src/media/probe-cache";
import { lstat, readFile, stat, unlink } from "node:fs/promises";

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (!dir) continue;
    rmSync(dir, { recursive: true, force: true });
  }
});

function tempDir(prefix: string): string {
  const dir = mkdtempSync(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

function setupRepo() {
  const db = openDatabase(":memory:");
  return { db, repo: testStores(db) };
}

describe("importer file selection", () => {
  function fixture(mediaType: "audio" | "ebook") {
    const source = tempDir("books-selection-");
    const library = tempDir("books-library-");
    const db = openDatabase(":memory:");
    const repo = testStores(db);
    const { id: bookId } = repo.catalog.createBook({ title: "Test", author: "Author" });
    const release = repo.bookReleases.create({ bookId, provider: "fixture", title: "Test", mediaType,
      infoHash: "a".repeat(40), url: "https://example.test", status: "downloaded" });
    const run = (selectedPaths?: string[]) => importReleaseFromPath(publication(repo,release,library), release, source, library, { selectedPaths });
    const duration = spyOn(probe, "getDurationSeconds").mockReturnValue(1);
    return { source, library, repo, release, run, [Symbol.dispose]() { duration.mockRestore(); db.close(); } };
  }

  test("explicit M4B parts retain selection order and exact coverage", async () => {
    using f = fixture("audio");
    const first = path.join(f.source, "z.m4b");
    const second = path.join(f.source, "a.m4b");
    writeFileSync(first, "one");
    writeFileSync(second, "second");
    writeFileSync(path.join(f.source, "alternate.m4b"), "another edition");
    const { assetId, linkedFiles } = await f.run(["z.m4b", second]);
    expect(f.repo.assets.listAssetsByBook(f.release.book_id)).toMatchObject([
      { id: assetId, kind: "multi", mime: "audio/mp4", total_size: 9, duration_ms: 2000 },
    ]);
    expect(f.repo.assets.getAssetFiles(assetId)).toMatchObject([
      { source_path: first, start: 0, end: 2, title: "Part 1" },
      { source_path: second, start: 3, end: 8, title: "Part 2" },
    ]);
    expect(await Promise.all(linkedFiles.map(file => readFile(file, "utf8")))).toEqual(["one", "second"]);
  });

  test("automatic audio selection still prefers the largest MPEG-4 file", async () => {
    using f = fixture("audio");
    writeFileSync(path.join(f.source, "sample.m4b"), "one");
    writeFileSync(path.join(f.source, "full.m4b"), "complete");
    writeFileSync(path.join(f.source, "other.mp3"), "a larger MP3");
    const { linkedFiles } = await f.run();
    expect(linkedFiles).toHaveLength(1);
    expect(await readFile(linkedFiles[0]!, "utf8")).toBe("complete");
  });

  test("automatic worker selection stays within the downloader's inventory for a bundle", async () => {
    using f = fixture("audio");
    const audio = path.join(f.source, "book.mp3");
    const ebook = path.join(f.source, "book.pdf");
    writeFileSync(audio, "audio");
    writeFileSync(ebook, "ebook");
    writeFileSync(path.join(f.source, "unowned.m4b"), "not in the download");
    const job = f.repo.jobs.createJob({ type: "import", bookId: f.release.book_id, releaseId: f.release.id,
      payload: { basePath: f.source, selectedPaths: [audio, ebook] } });
    await processImportJob({ db: f.repo.db, getSettings: () => defaultSettings({ libraryRoot: f.library }), onLog() {} }, job);
    const [asset] = f.repo.assets.listAssetsByBook(f.release.book_id);
    expect(f.repo.assets.getAssetFiles(asset!.id).map(file => file.source_path)).toEqual([audio]);
  });

  test("an incompatible agent selection cannot fall back to an unreviewed ebook", async () => {
    using f = fixture("ebook");
    const inventory = ["a.epub", "b.epub", "c.epub"].map(name => path.join(f.source, name));
    for (const file of inventory) await createMinimalEpub(file, path.basename(file));
    const job = f.repo.jobs.createJob({ type: "import", bookId: f.release.book_id, releaseId: f.release.id,
      payload: { basePath: f.source, selectedPaths: inventory, preferAgentFirst: true } });
    await expect(processImportJob({
      db: f.repo.db, getSettings: () => defaultSettings({ libraryRoot: f.library, agents: { apiKey: "fixture" } }), onLog() {},
      modelProvider: model([{ selectedIndices: [1, 2], confidence: 1, reason: "Reviewed B and C" }]).provider,
    }, job)).rejects.toThrow("Select exactly one ebook file");
    expect(f.repo.assets.listAssetsByBook(f.release.book_id)).toEqual([]);
    expect(f.repo.bookReleases.get(f.release.id)?.status).toBe("downloaded");
  });

  for (const [media, paths] of [
    ["audio", ["part.m4b", "part.mp3"]],
    ["audio", ["part.m4b", "cover.jpg"]],
    ["ebook", ["book.epub", "book.pdf"]],
  ] as const) test(`rejects incompatible explicit files: ${paths.join(", ")}`, async () => {
    using f = fixture(media);
    for (const file of paths) writeFileSync(path.join(f.source, file), "fixture");
    await expect(f.run([...paths])).rejects.toBeInstanceOf(ImportSelectionError);
    expect(f.repo.assets.listAssetsByBook(f.release.book_id)).toEqual([]);
    expect(f.repo.bookReleases.get(f.release.id)?.status).toBe("downloaded");
  });
});

test("import status and file ownership commit together and replay without source", async () => {
  const root = tempDir("podible-book-commit-");
  const file = path.join(root, "library.sqlite");
  const source = path.join(root, "fixture.pdf");
  writeFileSync(source, "%PDF-1.4\nfixture");
  const settings = defaultSettings({ libraryRoot: path.join(root, "library") });
  const context = (repo: TestStores) => ({ db: repo.db, getSettings: () => settings, onLog() {} });
  const db = openDatabase(file);
  const repo = testStores(db);
  const { id: bookId } = repo.catalog.createBook({ title: "Test", author: "Author" });
  const release = repo.bookReleases.create({ bookId, provider: "fixture", title: "Test PDF",
    mediaType: "ebook", infoHash: "a".repeat(40), url: "https://example.test", status: "downloaded" });
  const job = repo.jobs.createJob({ type: "import", bookId, releaseId: release.id, maxAttempts:1,
    payload: { basePath: source, selectedPaths: [source] } });
  db.exec(`CREATE TEMP TRIGGER stop_import BEFORE UPDATE OF phase ON lifecycle_acquisitions
    WHEN NEW.phase='imported' BEGIN SELECT RAISE(ABORT,'completion blocked'); END;`);
  await expect(processImportJob(context(repo), job)).rejects.toThrow("completion blocked");
  expect(repo.assets.listAssetsByBook(bookId)).toHaveLength(0);
  expect(repo.assets.listManifestationsByBook(bookId)).toHaveLength(0);
  expect(repo.bookReleases.get(release.id)?.status).toBe("downloaded");
  expect(repo.jobs.listJobsByType("acquire")).toHaveLength(0);
  expect(db.query("SELECT * FROM lifecycle_publications").all()).toEqual([]);
  db.exec("DROP TRIGGER stop_import");
  expect(repo.jobs.getJob(job.id)?.status).toBe("failed");
  await tickJob(context(repo), repo.jobs.createJob({ type: "reconcile" }).id);
  expect(repo.jobs.listJobsByType("import").map(row => row.id)).toEqual([job.id]);
  const resumedImport = repo.jobs.retryJob(job.id);
  repo.bookReleases.setStatus(release.id, "failed", "changed after retry");
  await expect(processImportJob(context(repo), resumedImport)).rejects.toThrow("Book release changed");
  expect(repo.assets.listAssetsByBook(bookId)).toHaveLength(0);
  const retry = repo.jobs.retryJob(job.id);
  expect(retry.payload_json).toBe(job.payload_json);
  // Commit the import but close the database before the worker acknowledges it.
  await processImportJob(context(repo), retry, "before-completion");
  expect(repo.jobs.getJobStatus(job.id)).toBe("queued");
  expect(repo.bookReleases.get(release.id)?.status).toBe("imported");
  const asset = repo.assets.findAssetByImportKey(`import:${job.id}`)!;
  expect(repo.assets.editions(bookId).ebookAsset?.id).toBe(asset.id);
  db.close();
  await unlink(source);
  using restarted = openDatabase(file);
  const resumed = testStores(restarted);
  await processImportJob(context(resumed), resumed.jobs.getJob(job.id)!);
  const replay = importReleaseFromPath(publication(resumed,release,settings.libraryRoot), release, null, settings.libraryRoot, { importKey: `import:${job.id}` });
  restarted.run("UPDATE assets SET sequence_in_manifestation=2 WHERE id=?", [asset.id]);
  await expect(replay).rejects.toThrow("Import changed during recovery");
  await expect(importReleaseFromPath(publication(resumed,release,settings.libraryRoot), release, null, settings.libraryRoot, {
    importKey: `import:${job.id}`, sequenceInManifestation: 0,
  })).rejects.toThrow("Import replay belongs");
  restarted.run("UPDATE assets SET sequence_in_manifestation=0 WHERE id=?", [asset.id]);
  expect(resumed.assets.listAssetsByBook(bookId).map(row => row.id)).toEqual([asset.id]);
  expect(resumed.assets.editions(bookId).ebookAsset?.id).toBe(asset.id);
  expect(resumed.jobs.listJobsByType("acquire")).toHaveLength(0);
  expect(restarted.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

async function createMinimalEpub(filePath: string, text: string): Promise<void> {
  const zip = new JSZip();
  zip.file("mimetype", "application/epub+zip", { compression: "STORE" });
  zip.file(
    "META-INF/container.xml",
    `<?xml version="1.0"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles>
    <rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/>
  </rootfiles>
</container>`
  );
  zip.file(
    "OEBPS/content.opf",
    `<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="2.0" unique-identifier="BookId">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>Test Book</dc:title>
    <dc:creator>Test Author</dc:creator>
    <dc:language>en</dc:language>
    <dc:identifier id="BookId">urn:uuid:test-book</dc:identifier>
  </metadata>
  <manifest>
    <item id="ch1" href="chapter1.xhtml" media-type="application/xhtml+xml"/>
  </manifest>
  <spine>
    <itemref idref="ch1"/>
  </spine>
</package>`
  );
  zip.file(
    "OEBPS/chapter1.xhtml",
    `<?xml version="1.0" encoding="utf-8"?>
<html xmlns="http://www.w3.org/1999/xhtml"><body><p>${text}</p></body></html>`
  );
  writeFileSync(filePath, Buffer.from(await zip.generateAsync({ type: "uint8array" })));
}

describe("importer path collisions", () => {
  test("allocates a unique library path when a different source collides with an existing import path", async () => {
    const { db, repo } = setupRepo();
    const libraryRoot = tempDir("books-lib-");
    const srcA = tempDir("books-src-a-");
    const srcB = tempDir("books-src-b-");

    const sourceA = path.join(srcA, "book.epub");
    const sourceB = path.join(srcB, "book.epub");
    await createMinimalEpub(sourceA, "First ebook content");
    await createMinimalEpub(sourceB, "Second ebook content");

    const book = repo.catalog.createBook({ title: "Twilight", author: "Stephenie Meyer" });
    const release1 = repo.bookReleases.create({
      bookId: book.id,
      provider: "test",
      title: "Twilight [EPUB]",
      mediaType: "ebook",
      infoHash: "1111111111111111111111111111111111111111",
      url: "https://example.com/1.torrent",
      status: "downloaded",
    });
    const release2 = repo.bookReleases.create({
      bookId: book.id,
      provider: "test",
      title: "Twilight (other source) [EPUB]",
      mediaType: "ebook",
      infoHash: "2222222222222222222222222222222222222222",
      url: "https://example.com/2.torrent",
      status: "downloaded",
    });

    const import1 = await importReleaseFromPath(publication(repo,release1,libraryRoot), release1, sourceA, libraryRoot);
    const import2 = await importReleaseFromPath(publication(repo,release2,libraryRoot), release2, sourceB, libraryRoot);

    expect(import1.linkedFiles).toHaveLength(1);
    expect(import2.linkedFiles).toHaveLength(1);
    expect(import1.linkedFiles[0]).not.toBe(import2.linkedFiles[0]);
    expect(import1.linkedFiles[0]).toContain(`${path.sep}.podible${path.sep}content${path.sep}`);
    expect(import2.linkedFiles[0]).toContain(`${path.sep}.podible${path.sep}content${path.sep}`);

    const assets = repo.assets.listAssetsByBook(book.id);
    expect(assets).toHaveLength(2);
    const asset1 = assets.find((asset) => asset.source_release_id === release1.id);
    const asset2 = assets.find((asset) => asset.source_release_id === release2.id);
    const files1 = repo.assets.getAssetFiles(asset1!.id);
    const files2 = repo.assets.getAssetFiles(asset2!.id);
    expect(files1[0]?.path).toBe(import1.linkedFiles[0]);
    expect(files2[0]?.path).toBe(import2.linkedFiles[0]);
    expect(files1[0]?.path).not.toBe(files2[0]?.path);
    expect(files1[0]?.source_path).toBe(sourceA);
    expect(files2[0]?.source_path).toBe(sourceB);
    const entries = bookViewEntries(forBookViewEntries(repo), libraryRoot);
    expect(entries).toHaveLength(2);
    for (const entry of entries) {
      const view = path.join(libraryRoot, entry.relativePath);
      expect((await lstat(view)).isSymbolicLink()).toBe(true);
      expect(await readFile(view)).toEqual(await readFile(entry.contentPath));
    }
    expect((await stat(sourceA)).ino).toBe((await stat(files1[0]!.path)).ino);
    await unlink(sourceA);
    expect(await readFile(files1[0]!.path)).toEqual(await readFile(path.join(libraryRoot, entries.find((entry) => entry.contentPath === files1[0]!.path)!.relativePath)));

    db.close();
  });

  test("attaches imported assets to a requested manifestation", async () => {
    const { db, repo } = setupRepo();
    const libraryRoot = tempDir("books-lib-");
    const src = tempDir("books-src-manifestation-");
    const source = path.join(src, "book.epub");
    await createMinimalEpub(source, "Manifestation ebook content");

    const book = repo.catalog.createBook({ title: "New Moon", author: "Stephenie Meyer" });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "ebook", label: "Annotated EPUB" });
    const release = repo.bookReleases.create({
      bookId: book.id,
      provider: "test",
      title: "New Moon [EPUB]",
      mediaType: "ebook",
      infoHash: "3333333333333333333333333333333333333333",
      url: "https://example.com/3.torrent",
      status: "downloaded",
    });

    await importReleaseFromPath(publication(repo,release,libraryRoot), release, source, libraryRoot, {
      manifestationId: manifestation.id,
      sequenceInManifestation: 2,
      importNote: "Agent selected the EPUB file.",
    });

    const asset = repo.assets.listAssetsByManifestation(manifestation.id)[0];
    expect(asset?.source_release_id).toBe(release.id);
    expect(asset?.manifestation_id).toBe(manifestation.id);
    expect(asset?.sequence_in_manifestation).toBe(2);
    expect(asset?.import_note).toBe("Agent selected the EPUB file.");

    db.close();
  });
});
