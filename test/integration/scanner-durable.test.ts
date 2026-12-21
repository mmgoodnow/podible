import { mkdtemp, mkdir, rm, writeFile, stat } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import JSZip from "jszip";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { testStores, type TestStores } from "../fixtures/stores";
import { scanBooks } from "../fixtures/library-worker";
import { LostLease } from "../../src/runtime/lease";

async function fixture(run: (repo: TestStores, root: string, db: Database) => Promise<void>) {
  const root = await mkdtemp(path.join(os.tmpdir(), "scanner-durable-"));
  const db = new Database(path.join(root, "library.sqlite"));
  initializeApplication(db);
  const fetch = globalThis.fetch;
  // No metadata or cover requests leave this test process.
  globalThis.fetch = (async () => new Response(JSON.stringify({
    docs: [{ key: "/works/OL123W", title: "Fixture", author_name: ["Author"], language: ["eng"] }],
  }))) as unknown as typeof fetch;
  try {
    await run(testStores(db), path.join(root, "books"), db);
  } finally {
    globalThis.fetch = fetch;
    db.close();
    await rm(root, { recursive: true, force: true });
  }
}

async function addPdf(root: string, title: string) {
  const dir = path.join(root, "Author", title);
  await mkdir(dir, { recursive: true });
  await writeFile(path.join(dir, "book.pdf"), "%PDF-test");
  return dir;
}

test("scanner retry keeps committed assets and discovers new directories", async () => {
  await fixture(async (repo, root, db) => {
    const job = repo.jobs.createJob({ type: "full_library_refresh", maxAttempts: 2 });
    await addPdf(root, "A");
    await addPdf(root, "B");
    db.exec(`CREATE TRIGGER interrupt BEFORE INSERT ON asset_file_keys
      WHEN EXISTS (SELECT 1 FROM asset_file_keys)
      BEGIN SELECT RAISE(ABORT, 'second publication interrupted'); END`);
    await expect(scanBooks(db, repo, root)).rejects.toThrow("second publication interrupted");
    const a = repo.catalog.findBookByTitleAuthor("A", "Author")!;
    const original = repo.assets.listAssetsByBook(a.id);
    expect(original).toHaveLength(1);
    db.exec("DROP TRIGGER interrupt");
    db.exec("UPDATE operations SET due_ms=0 WHERE kind='full_library_refresh'");
    await addPdf(root, "C");
    await scanBooks(db, repo, root);
    expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
    expect(repo.assets.listAssetsByBook(a.id).map(asset => asset.id)).toEqual([original[0]!.id]);
    for (const title of ["B", "C"]) {
      const book = repo.catalog.findBookByTitleAuthor(title, "Author")!;
      expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(1);
    }
  });
});

test("scanner reconciles a published asset after losing the operation lease", async () => {
  await fixture(async (repo, root, db) => {
    const job = repo.jobs.createJob({ type: "full_library_refresh" });
    await addPdf(root, "Book");
    await expect(scanBooks(db, repo, root, () => {
      db.exec("UPDATE operations SET due_ms=0 WHERE kind='full_library_refresh'");
    })).rejects.toThrow(LostLease);
    const book = repo.catalog.findBookByTitleAuthor("Book", "Author")!;
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(1);
    await scanBooks(db, repo, root);
    expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(1);
    expect(repo.assets.listManifestationsByBook(book.id)).toHaveLength(1);
  });
});

test.each(["book.pdf", "book.mp3", "book.m4b"])("scanner rolls back %s manifestation and asset together on publication failure", async (filename) => {
  await fixture(async (repo, root, db) => {
    const dir = path.join(root, "Author", "Book");
    await mkdir(dir, { recursive: true });
    await writeFile(path.join(dir, filename), "fixture");
    db.exec(`CREATE TRIGGER interrupt AFTER INSERT ON asset_file_keys
      BEGIN SELECT RAISE(ABORT, 'publication failed'); END`);
    await expect(scanBooks(db, repo, root)).rejects.toThrow("publication failed");
    const book = repo.catalog.findBookByTitleAuthor("Book", "Author")!;
    expect(repo.assets.listManifestationsByBook(book.id)).toHaveLength(0);
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(0);
    db.exec("DROP TRIGGER interrupt");
    await scanBooks(db, repo, root);
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(1);
  });
});

test("scanner adopts ordered audio in place and a later scan cannot replace a published edition", async () => {
  await fixture(async (repo,root,db) => {
    const dir = await addPdf(root,"Book");
    const paths = ["01.mp3","02.mp3"].map(name=>path.join(dir,name));
    for (const file of paths) await writeFile(file,"track");
    const original = await Promise.all(paths.map(file=>stat(file)));
    db.exec(`CREATE TRIGGER require_staging BEFORE INSERT ON assets
      WHEN (SELECT preferred_score FROM manifestation_keys WHERE id=NEW.manifestation_id)>=0
      BEGIN SELECT RAISE(ABORT,'premature publication'); END`);
    await scanBooks(db, repo, root);
    const book = repo.catalog.findBookByTitleAuthor("Book","Author")!;
    const first = repo.assets.editions(book.id);
    const audio = first.audio!.containers[0]!;
    expect(audio.kind).toBe("multi");
    const files = repo.assets.getAssetFiles(audio.id);
    expect(files.map(file=>file.identity_path)).toEqual(paths);
    for (const [i,file] of files.entries()) {
      const {dev,ino} = original[i]!;
      expect(await stat(file.path)).toMatchObject({dev,ino});
    }
    await writeFile(path.join(dir,"new.m4b"),"another recording");
    const epub = new JSZip();
    epub.file("mimetype","application/epub+zip");
    epub.file("content.xhtml","<html><body>Another book</body></html>");
    await writeFile(path.join(dir,"new.epub"),await epub.generateAsync({type:"nodebuffer"}));
    await scanBooks(db, repo, root);
    const current = repo.assets.editions(book.id);
    expect(current.audio?.manifestation.id).toBe(first.audio?.manifestation.id);
    expect(current.ebookAsset?.id).toBe(first.ebookAsset?.id);
    expect(current.options).toHaveLength(4);
    expect((await scanBooks(db, repo, root)).assetsCreated).toBe(0);
    expect(db.query("SELECT * FROM lifecycle_publication_intents").all()).toEqual([]);
  });
});

test("scanner uses the context repository ownership guard before publication", async () => {
  await fixture(async (repo, root, db) => {
    repo.jobs.createJob({ type: "full_library_refresh" });
    await addPdf(root, "Book");
    const fetch = globalThis.fetch;
    globalThis.fetch = (async (...args: Parameters<typeof fetch>) => {
      db.exec("UPDATE operations SET due_ms=0 WHERE kind='full_library_refresh'");
      return fetch(...args);
    }) as typeof fetch;
    await expect(scanBooks(db, repo, root)).rejects.toThrow("lost exclusive ownership");
    const book = repo.catalog.findBookByTitleAuthor("Book", "Author")!;
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(0);
    expect(repo.assets.listManifestationsByBook(book.id)).toHaveLength(0);
  });
});
