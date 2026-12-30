import { claimOperation } from "../fixtures/operation-row";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase, initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { scopes } from "../../src/runtime/persistence/engine-feed-targets";
import { execFileSync } from "node:child_process";
import { archivedWorker } from "../fixtures/application";
import { fixture as libraryFixture } from "../fixtures/pressure";
import { scenario } from "../architecture/lifecycle-library";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";

// A withdrawn book is still recognizable. Only live demand authorizes work.
function wanted(db: Database, media: "audio" | "ebook", id: number) {
  return (scopes(db, media, ["book:" + id]).get(id) ?? []).filter(r => r.demand !== null).map(r => r.item);
}

function fixture(db: Database) {
  initializeApplication(db);
  expect(db.query("SELECT type FROM sqlite_schema WHERE name='book_requests'").get()).toBeNull();
  const repo = testStores(db);
  const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
  return { repo, reader };
}

test("last withdrawal stops discovery without losing the book, even across offline conversion", async () => {
  await using temp = await fs.mkdtempDisposable(path.join(os.tmpdir(),"book-claim-"));
  const file = path.join(temp.path,"library.sqlite");
  const {id,reader,requestId} = JSON.parse(execFileSync(process.execPath, ["-e", `
    import { openDatabase } from "./src/db";
    import { testStores } from "./test/fixtures/stores";
    using db = openDatabase(process.env.FIXTURE);
    const repo = testStores(db);
    const reader = repo.identity.upsertUser({ provider:"local",providerUserId:"reader",username:"reader" });
    const {id} = repo.catalog.createBook({ title:"Atlas",author:"A",addedByUserId:reader.id });
    const [{requestId}] = repo.catalog.claims(repo.catalog.getBook(id));
    if (!repo.catalog.withdrawRequest(id,reader.id)) throw Error("Expected the previous reader to withdraw");
    console.log(JSON.stringify({id,reader,requestId}));
  `], { cwd:archivedWorker(61),encoding:"utf8",env:{...process.env,FIXTURE:file} }));
  using db = openDatabase(file);
  const repo = testStores(db);
  const check = () => {
    const book = repo.catalog.getBook(id)!;
    expect(book.title).toBe("Atlas");
    expect(repo.catalog.claims(book)).toEqual([]);
    for (const media of ["ebook","audio"] as const) expect(wanted(db, media, id)).toEqual([]);
    expect(repo.catalog.withdrawRequest(id, reader.id)).toBe(false);
  };
  check();
  expect(db.query("SELECT withdrawn_at FROM lifecycle_requests WHERE source='direct'").values()).toEqual([[expect.any(String)]]);
  repo.catalog.recordRequest(id, reader.id);
  expect(repo.catalog.claims(repo.catalog.getBook(id)!)).toMatchObject([{ requestId, userId:reader.id, source:"direct" }]);
  expectDemand(db,id,reader.id);
  expect(repo.catalog.withdrawRequest(id,reader.id)).toBe(true);
  check();
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("evicting audio suppresses only audio until a repeat request, without losing membership", () => {
  using db = new Database(":memory:");
  const {repo,reader} = fixture(db);
  const {id} = repo.catalog.createBook({title:"Atlas",author:"A",addedByUserId:reader.id});
  const book = repo.catalog.getBook(id)!;
  const claims = repo.catalog.claims(book);
  const key = {namespace:"item",id:"audio:"+id};
  repo.retention.evict(key,{expectedRevision:0,reason:"Storage pressure"});
  const reopened = testStores(db);
  expect(wanted(db, "audio", id)).toEqual([]);
  expect(wanted(db, "ebook", id)).toEqual(["ebook:" + id]);
  expect(reopened.catalog.claims(book)).toEqual(claims);
  reopened.catalog.recordRequest(id,reader.id);
  expect(wanted(db, "audio", id)).toEqual(["audio:" + id]);
  expect(reopened.catalog.claims(book)).toEqual(claims);
  expect(reopened.retention.events(key).map(event=>event.action)).toEqual(["evicted","requested"]);
});

test("missing imported book membership is not an implicit withdrawal", () => {
  using db = new Database(":memory:");
  const {repo} = fixture(db);
  const {id} = repo.catalog.createBook({title:"Atlas",author:"A"});
  const book = repo.catalog.getBook(id)!;
  expect(repo.catalog.claims(book)).toMatchObject([{source:"library"}]);
  db.run("DELETE FROM lifecycle_request_items");
  expect(() => repo.catalog.claims(book)).toThrow(/Missing book demand/);
});

function expectDemand(db: Database, bookId: number, userId: number | null) {
  const requests = db.query<{ id: number; user_id: number }, [number]>(
    `SELECT k.id,r.user_id FROM book_request_keys k JOIN lifecycle_requests r ON r.id='book:' || k.id
      WHERE k.book_id=? AND r.withdrawn_at IS NULL`
  ).all(bookId);
  expect(requests).toEqual(userId === null ? [] : [{ id: expect.any(Number), user_id: userId }]);
  const rows = db.query(`SELECT id,item_id,source,user_id FROM lifecycle_demands
    WHERE item_id IN (?,?) AND withdrawn_at IS NULL ORDER BY item_id`).all(`audio:${bookId}`, `ebook:${bookId}`);
  expect(rows).toEqual(["audio", "ebook"].map(format => ({
    id: userId === null ? `library:${bookId}` : `book:${requests[0]!.id}`,
    item_id: `${format}:${bookId}`, source: userId === null ? "library" : "direct", user_id: userId,
  })));
}

test("a direct request takes over a previously adopted claim without replacing its identity", () => {
  using db = new Database(":memory:");
  const { repo, reader } = fixture(db);
  const added = "2025-01-01T00:00:00.000Z";
  const {id} = repo.catalog.createBook({title:"Adopted",author:"A. Writer",addedByUserId:reader.id});
  const book = repo.catalog.getBook(id)!;
  const claim = repo.catalog.claims(book)[0]!;
  if (!("requestId" in claim)) throw new Error("Missing adopted claim");
  const {requestId} = claim;
  db.run("UPDATE lifecycle_requests SET source='adopted', created_at=? WHERE id=?", [added,"book:"+requestId]);
  expect(repo.catalog.claims(book)).toEqual([{ requestId, source: "adopted", userId: reader.id, createdAt: added }]);
  const requested = "2026-01-01T00:00:00.000Z";
  repo.catalog.recordRequest(book.id, reader.id, requested);
  expect(repo.catalog.claims(book)).toEqual([{ requestId, source: "direct", userId: reader.id, createdAt: requested }]);
  expectDemand(db, book.id, reader.id);
});

test("books keep other readers' demand, stop after the last withdrawal and can be requested again", () => {
  using db = new Database(":memory:");
  const { repo, reader } = fixture(db);
  const other = repo.identity.upsertUser({ provider: "local", providerUserId: "other", username: "other" });
  const book = repo.catalog.createBook({ title: "Imported", author: "A. Writer" });
  const discovery = (requested: boolean) => {
    for (const media of ["audio", "ebook"] as const)
      expect(wanted(db, media, book.id)).toEqual(requested ? [media + ":" + book.id] : []);
  };
  expectDemand(db, book.id, null);
  discovery(true);
  const claims = () => repo.catalog.claims(repo.catalog.getBook(book.id)!);
  repo.catalog.recordRequest(book.id, reader.id);
  expectDemand(db, book.id, reader.id);
  repo.catalog.recordRequest(book.id, other.id);
  expect(claims()).toHaveLength(2);
  expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
  expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(false);
  expectDemand(db, book.id, other.id);
  discovery(true);
  expect(repo.catalog.withdrawRequest(book.id, other.id)).toBe(true);
  expect(claims()).toEqual([]);
  discovery(false);
  expect(db.query("SELECT id FROM lifecycle_demands WHERE withdrawn_at IS NULL").all()).toEqual([]);

  const renewed = "2030-01-01T00:00:00.000Z";
  repo.catalog.recordRequest(book.id, reader.id, renewed);
  repo.catalog.recordRequest(book.id, reader.id, "2030-01-02T00:00:00.000Z");
  expect(claims()).toMatchObject([{ source: "direct", userId: reader.id, createdAt: renewed }]);
  expectDemand(db, book.id, reader.id);
  discovery(true);
  repo.bookReleases.create({ bookId: book.id, provider: "fixture", title: "Abandoned", mediaType: "audio",
    infoHash: "b".repeat(40), url: "fixture", status: "failed" });
  expect(repo.catalog.deleteBook(book.id)).toBe(true);
  expect(db.query("SELECT id FROM lifecycle_acquisitions").all()).toEqual([]);
  expect(db.query("SELECT id FROM book_offers").all()).toEqual([]);
  expect(repo.catalog.getBook(book.id)).toBeNull();
  expect(db.query("SELECT id FROM lifecycle_demands WHERE item_id IN (?,?)")
    .all(`audio:${book.id}`, `ebook:${book.id}`)).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("last withdrawal closes only the requesting acquisition and leaves the running transfer alone", async () => {
  await using f = await libraryFixture();
  const app = await scenario(f, "shared-book-writer");
  const { repo, user:reader } = f;
  const {id:bookId} = repo.catalog.createBook({title:"Low Tide",author:"Reed",addedByUserId:reader.id});
  const other = repo.identity.upsertUser({ provider:"local",providerUserId:"other",username:"other" });
  repo.catalog.recordRequest(bookId, other.id);
  await app.present([{ title:"Low Tide Reed EPUB", media:"ebook", path:"Low Tide Reed.epub", file:"book.epub", incomplete:true }]);
  const {acquisitionId} = await app.rpc("library.acquire", {bookId,media:["ebook"]});
  await app.run();
  expect(app.count("accepted")).toBe(1);
  const owner = () => repo.operations.get("acquisition:" + acquisitionId)!;
  const before = owner();
  const transfers = () => app.sql("SELECT id,native_id FROM lifecycle_transfers");
  const existing = transfers();
  expect(existing).toHaveLength(1);
  expect(before.status).toBe("waiting");

  const observer = repo.catalog.createBook({title:"Collected works",author:"Reed",addedByUserId:other.id});
  const {id} = repo.jobs.admit({kind:"book",bookId:observer.id,formats:["ebook"]}).primary!.acquisition;
  const claim = claimOperation(repo.operations, acquisitionWork.kind, { ...acquisitionWork, id: "acquisition:" + id })!;
  repo.operations.advance(claim,()=>({to:"waiting",stage:before.stage,
    deadline:Date.now()+60_000,state:JSON.parse(before.state_json!)}));
  const unrelated = () => repo.operations.get("acquisition:" + id)!;
  const untouched = unrelated();
  expect(repo.catalog.withdrawRequest(bookId, reader.id)).toBe(true);
  expect(owner()).toEqual(before);
  expect(repo.catalog.withdrawRequest(bookId, other.id)).toBe(true);
  expect(owner().status).toBe("cancelled");
  expect(unrelated()).toEqual(untouched);
  expect(transfers()).toEqual(existing);
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(transfers()).toEqual(existing);
  expect(app.notices()).toBe(0);
  expect(unrelated()).toEqual(untouched);
}, 30_000);

test("a requested book keeps both format claims through download and ebook import", async () => {
  await using f = await libraryFixture();
  const app = await scenario(f, "shared-book-demand");
  const {repo,db,user:reader} = f;
  const {id} = repo.catalog.createBook({title:"Low Tide",author:"Reed",addedByUserId:reader.id});
  expectDemand(db,id,reader.id);
  await app.present([{ title:"Low Tide Reed EPUB", media:"ebook", path:"Low Tide Reed.epub", file:"book.epub" }]);
  const {acquisitionId} = await app.rpc("library.acquire",{bookId:id,media:["ebook"]});
  await app.run("crash");
  expectDemand(db,id,reader.id);
  expect(app.count("accepted")).toBe(1);
  expect(app.notices()).toBe(0);
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toEqual(["ebook:"+id]);
  expect(app.notices()).toBe(1);
  const {playback} = (await app.rpc("library.get",{bookId:id})).book;
  const bytes = await fs.readFile(path.join(f.root,"book.epub"));
  expect(await app.download(playback.ebook.downloadUrl)).toEqual(bytes);
  expect(db.query(`SELECT t.native_id,f.size_bytes FROM lifecycle_transfer_files x
    JOIN lifecycle_transfers t ON t.id=x.transfer_id JOIN lifecycle_files f ON f.id=x.file_id`).values())
    .toEqual([[expect.any(String),bytes.length]]);
  expect(db.query(`SELECT a.id,a.status,m.item_id FROM lifecycle_acquisitions a
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id`).values())
    .toEqual([[acquisitionId,"finished","ebook:"+id]]);
  expect(repo.catalog.claims(repo.catalog.getBook(id)!)).toMatchObject([{ userId: reader.id, source: "direct" }]);
  expectDemand(db,id,reader.id);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
}, 30_000);
