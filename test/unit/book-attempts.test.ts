import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration, initializeApplication } from "../../src/db";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { convertApplication } from "../../src/db/lifecycle/application";
import { BookReleases } from "../../src/library/book-releases";
import { BooksRepo } from "../../src/repo";

const offer = { bookId: 7, provider: "fixture", providerGuid: "guid", title: "Atlas",
  mediaType: "ebook" as const, infoHash: "A".repeat(40), url: "fixture" };

function historicalRelease(db: Database, status: "snatched" | "failed") {
  db.exec("PRAGMA foreign_keys=ON");
  installPreCutoverSchema(db);
  finalizeJobJournalMigration(db);
  db.exec("INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Atlas','Author','then','then')");
  db.run(`INSERT INTO releases(id,book_id,provider,provider_guid,title,media_type,info_hash,url,snatched_at,status,error,updated_at)
    VALUES(11,7,'fixture','guid','Atlas','ebook',?,'fixture','then',?,?,'later')`,
    [offer.infoHash.toLowerCase(), status, status === "failed" ? "unavailable" : null]);
}

test("download and import jobs share an acquisition link before and after conversion", () => {
  using db = new Database(":memory:");
  historicalRelease(db, "snatched");
  db.exec(`
    CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY) STRICT;
    INSERT INTO operation_cutover VALUES(1);
    INSERT INTO jobs(id,type,book_id,release_id,created_at) VALUES(5,'download',7,11,'then');
    INSERT INTO job_executions(job_id,run_id) VALUES(5,'job:download:5:0');
    INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms)
      VALUES('job:download:5:0','download','download','{"v":1,"jobId":5,"generation":0}','ready',0,0);
  `);
  convertApplication(db);
  initializeApplication(db);
  const repo = new BooksRepo(db);
  expect(repo.getJobStatus(5)).toBe("queued");
  const release = repo.bookReleases.get(11)!;
  const imported = repo.createJob({ type:"import", releaseId:release.id,bookId:offer.bookId });
  expect(db.query("SELECT id,acquisition_id FROM jobs ORDER BY id").values()).toEqual([
    [5,"book:" + release.id],[imported.id,"book:" + release.id],
  ]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("converted releases project shared progress and preserve the offer key", () => {
  using db = new Database(":memory:");
  historicalRelease(db, "failed");
  convertApplication(db);
  initializeApplication(db);
  const releases = new BookReleases(db, () => {});
  const first = releases.get(11)!;
  expect(first).toMatchObject({ id: 11, status: "failed", error: "unavailable", snatched_at: "then", updated_at: "later" });
  expect(releases.byProviderGuid("fixture", "guid")).toEqual(first);
  expect(db.query("SELECT * FROM book_offers").get()).toEqual({
    id: first.id, book_id: 7, title: "Atlas",
    media_type: "ebook", info_hash: offer.infoHash.toLowerCase(), size_bytes: null, url: "fixture",
  });
  expect(db.query(`SELECT "table" FROM pragma_foreign_key_list('assets') WHERE "from"='source_release_id'`).get())
    .toEqual({ table: "book_offers" });
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='releases'").get()).toBeNull();
  expect(releases.setStatus(first.id, "downloaded").error).toBeNull();
  expect(releases.downloadedWithoutAssets()).toEqual([{ id: first.id }]);
  expect(db.query("SELECT status,finished_at FROM lifecycle_acquisitions").get())
    .toEqual({ status: "open", finished_at: null });
  expect(() => releases.create(offer)).toThrow();
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("offer, shared attempt and progress use one guarded transaction", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const book = new BooksRepo(db).catalog.createBook({ title: "Atlas", author: "Author" });
  const input = { ...offer, bookId: book.id };
  let owned = true;
  const releases = new BookReleases(db, () => {
    expect(db.inTransaction).toBe(true);
    if (!owned) throw new Error("lease lost");
  });
  const history = db.query("SELECT * FROM lifecycle_events ORDER BY sequence");
  const before = history.all();
  db.exec(`CREATE TEMP TRIGGER fail_progress BEFORE UPDATE OF phase ON lifecycle_acquisitions
    BEGIN SELECT RAISE(ABORT,'progress blocked'); END`);
  expect(() => releases.create(input)).toThrow("progress blocked");
  expect(history.all()).toEqual(before);
  for (const table of ["book_offers", "lifecycle_acquisitions", "lifecycle_acquisition_items"])
    expect(db.query("SELECT * FROM " + table).all()).toEqual([]);
  db.exec("DROP TRIGGER fail_progress");
  const row = releases.create({ ...input, status: "imported" });
  expect(releases.byProviderGuid("fixture", "guid")).toEqual(row);
  expect(db.query("SELECT * FROM lifecycle_acquisition_items").get())
    .toEqual({ acquisition_id: "book:" + row.id, item_id: "ebook:" + book.id, reserved: 1 });
  expect(db.query("SELECT * FROM lifecycle_acquisitions").get()).toMatchObject({
    id: "book:" + row.id, reason: "snatch", phase: "imported", status: "finished",
    created_at: row.snatched_at, updated_at: row.updated_at, finished_at: row.updated_at, error: null,
  });
  expect(() => db.transaction(() => {
    releases.setStatus(row.id, "failed", "bad file");
    throw new Error("rollback");
  })()).toThrow("rollback");
  owned = false;
  expect(() => releases.setStatus(row.id, "failed")).toThrow("lease lost");
  expect(() => releases.create(input)).toThrow("lease lost");
  expect(releases.get(row.id)).toEqual(row);
});
