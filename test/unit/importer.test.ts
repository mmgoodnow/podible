import { forBookViewEntries } from "../fixtures/inputs";
import { publication } from "../fixtures/book-publication";
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import JSZip from "jszip";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";

import { openDatabase } from "../../src/db";
import { ImportSelectionError } from "@podible/books/files";
import { importReleaseFromPath } from "../../src/library/importer";
import { testStores } from "../fixtures/stores";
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

function download(library:string,prefix:string) {
  const downloads=path.join(library,".podible","downloads");
  mkdirSync(downloads,{recursive:true});
  return mkdtempSync(path.join(downloads,prefix));
}

function setupRepo() {
  const db = openDatabase(":memory:");
  return { db, repo: testStores(db) };
}

describe("importer file selection", () => {
  function fixture(mediaType: "audio" | "ebook") {
    const library = tempDir("books-library-");
    const source = download(library,"books-selection-");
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
    const srcA = download(libraryRoot,"books-src-a-");
    const srcB = download(libraryRoot,"books-src-b-");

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
    expect((await lstat(sourceA)).isSymbolicLink()).toBe(true);
    expect((await stat(files1[0]!.path)).nlink).toBe(1);
    expect((await stat(sourceA)).ino).toBe((await stat(files1[0]!.path)).ino);
    await unlink(sourceA);
    expect(await readFile(files1[0]!.path)).toEqual(await readFile(path.join(libraryRoot, entries.find((entry) => entry.contentPath === files1[0]!.path)!.relativePath)));

    db.close();
  });

  test("attaches imported assets to a requested manifestation", async () => {
    const { db, repo } = setupRepo();
    const libraryRoot = tempDir("books-lib-");
    const src = download(libraryRoot,"books-src-manifestation-");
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
