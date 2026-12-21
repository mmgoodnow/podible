import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { BookReleases } from "../../src/library/book-releases";
import { testStores } from "../fixtures/stores";

const offer = { bookId: 7, provider: "fixture", providerGuid: "guid", title: "Atlas",
  mediaType: "ebook" as const, infoHash: "A".repeat(40), url: "fixture" };

test("reimports link to the original book acquisition", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Atlas",author:"Author"}).id;
  const release = repo.bookReleases.create({...offer, bookId});
  const imported = repo.jobs.createJob({ type:"import", releaseId:release.id,bookId });
  expect(db.query("SELECT id,acquisition_id FROM jobs ORDER BY id").values()).toEqual([
    [imported.id,"book:" + release.id],
  ]);
  expect(release.status).toBe("snatched");
  expect(repo.jobs.acquisitionScope(imported).action).toBe("initial");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test.each([
  ["initial", "initial", "initial", "unknown"],
  ["manual", "initial", "manual", "independent"],
  ["upgrade", "upgrade", "upgrade", "unknown"],
  ["recovery", "recovery", "recovery", "unknown"],
] as const)("standalone book import keeps intent separate from source provenance (%s)", (reason, action, source, authority) => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Atlas",author:"Author"}).id;
  const release = repo.bookReleases.create({...offer, bookId, reason, status:"downloaded"});
  const job = repo.jobs.createJob({type:"import", bookId, releaseId:release.id});
  expect(db.query(`SELECT a.reason, a.authority, s.reason AS source, s.authority AS sourceAuthority
    FROM lifecycle_acquisitions a JOIN lifecycle_release_sources s ON s.acquisition_id=a.id
    WHERE s.release_id=?`).get("book:"+release.id)).toEqual({
    reason:action, authority:"unknown", source, sourceAuthority:authority,
  });
  expect(repo.jobs.acquisitionScope(job).action).toBe(action);
});

test.each(["snatch", "manual", "invalid"])("book imports reject stored acquisition reason %s", reason => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Atlas",author:"Author"}).id;
  const release = repo.bookReleases.create({...offer, bookId, status:"imported"});
  const job = repo.jobs.createJob({type:"import", bookId, releaseId:release.id});
  expect(db.run("UPDATE lifecycle_acquisitions SET reason=? WHERE id=?", [reason, "book:"+release.id]).changes).toBe(1);
  expect(() => repo.jobs.acquisitionScope(job)).toThrow("Invalid acquisition reason");
});

test("failed releases project shared progress and preserve the offer key", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const bookId = testStores(db).catalog.createBook({title:"Atlas",author:"Author"}).id;
  const releases = new BookReleases(db, () => {});
  const created = releases.create({...offer, bookId});
  releases.setStatus(created.id, "failed", "unavailable");
  const first = releases.get(created.id)!;
  expect(first).toMatchObject({ status: "failed", error: "unavailable", snatched_at: created.snatched_at });
  expect(releases.byProviderGuid("fixture", "guid")).toEqual(first);
  expect(db.query("SELECT * FROM book_offers").get()).toEqual({
    id: first.id, book_id: bookId, title: "Atlas",
    media_type: "ebook", info_hash: offer.infoHash.toLowerCase(), size_bytes: null, url: "fixture",
  });
  expect(db.query(`SELECT "table" FROM pragma_foreign_key_list('assets') WHERE "from"='source_release_id'`).get())
    .toEqual({ table: "book_offers" });
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='releases'").get()).toBeNull();
  expect(releases.setStatus(first.id, "downloaded").error).toBeNull();
  expect(releases.downloadedWithoutAssets()).toEqual([{ id: first.id }]);
  expect(db.query("SELECT status,finished_at FROM lifecycle_acquisitions").get())
    .toEqual({ status: "open", finished_at: null });
  expect(() => releases.create({...offer, bookId})).toThrow();
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("offer, shared attempt and progress use one guarded transaction", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const book = testStores(db).catalog.createBook({ title: "Atlas", author: "Author" });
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
    id: "book:" + row.id, reason: "initial", phase: "imported", status: "finished",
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
