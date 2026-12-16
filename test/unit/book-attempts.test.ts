import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { BookReleases } from "../../src/library/book-releases";
import { BooksRepo } from "../../src/repo";

const offer = { bookId: 7, provider: "fixture", providerGuid: "guid", title: "Atlas",
  mediaType: "ebook" as const, infoHash: "A".repeat(40), url: "fixture" };

function setup(db: Database) {
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  db.exec("INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Atlas','Author','then','then')");
}

test("download and import jobs share an acquisition link before and after conversion", () => {
  using db = new Database(":memory:");
  setup(db);
  const repo = new BooksRepo(db);
  const release = repo.bookReleases.create(offer);
  const download = repo.createJob({ type:"download", releaseId:release.id,bookId:offer.bookId });
  convertApplication(db);
  const imported = repo.createJob({ type:"import", releaseId:release.id,bookId:offer.bookId });
  expect(db.query("SELECT id,acquisition_id FROM jobs ORDER BY id").values()).toEqual([
    [download.id,"book:" + release.id],[imported.id,"book:" + release.id],
  ]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("converted releases project shared progress and preserve the offer key", () => {
  using db = new Database(":memory:");
  setup(db);
  const releases = new BookReleases(db, () => {});
  const first = releases.create(offer);
  const failed = releases.setStatus(first.id, "failed", "unavailable");
  convertApplication(db);
  expect(releases.get(first.id)).toEqual(failed);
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
  setup(db);
  convertApplication(db);
  let owned = true;
  const releases = new BookReleases(db, () => {
    expect(db.inTransaction).toBe(true);
    if (!owned) throw new Error("lease lost");
  });
  const history = db.query("SELECT * FROM lifecycle_events ORDER BY sequence");
  const before = history.all();
  db.exec(`CREATE TEMP TRIGGER fail_progress BEFORE UPDATE OF phase ON lifecycle_acquisitions
    BEGIN SELECT RAISE(ABORT,'progress blocked'); END`);
  expect(() => releases.create(offer)).toThrow("progress blocked");
  expect(history.all()).toEqual(before);
  for (const table of ["book_offers", "lifecycle_acquisitions", "lifecycle_acquisition_items"])
    expect(db.query("SELECT * FROM " + table).all()).toEqual([]);
  db.exec("DROP TRIGGER fail_progress");
  const row = releases.create({ ...offer, status: "imported" });
  expect(releases.byProviderGuid("fixture", "guid")).toEqual(row);
  expect(db.query("SELECT * FROM lifecycle_acquisition_items").get())
    .toEqual({ acquisition_id: "book:" + row.id, item_id: "ebook:7", reserved: 1 });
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
  expect(() => releases.create(offer)).toThrow("lease lost");
  expect(releases.get(row.id)).toEqual(row);
});
