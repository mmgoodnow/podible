import { Database } from "bun:sqlite";
import { configureDelivery, drainDeliveries, addressFor } from "../fixtures/notifications";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { convertApplication } from "../fixtures/cutover/application";
import { runSnatch } from "../../src/library/service";
import { inspectMetainfo } from "../../src/media/metainfo";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { processDownloadJob } from "../fixtures/acquisition-plans";
import { bookDemand } from "../../src/worker/book-demand";
import { bookTorrentMetainfo, FakeBookTorrentClient } from "../mocks/book-torrent";

function migrate(db: Database) {
  db.exec("PRAGMA foreign_keys = ON");
  installPreCutoverSchema(db);
}

function fixture(db: Database) {
  initializeApplication(db);
  expect(db.query("SELECT type FROM sqlite_schema WHERE name='book_requests'").get()).toBeNull();
  const repo = new BooksRepo(db);
  const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader" });
  return { repo, reader };
}

test("last withdrawal stops discovery without losing the book, even across offline conversion", () => {
  using db = new Database(":memory:");
  migrate(db);
  db.exec(`
    INSERT INTO users(id,provider,provider_user_id,username,created_at,updated_at)
      VALUES(1,'local','reader','reader','then','then');
    INSERT INTO books(id,title,author,added_by_user_id,added_at,updated_at) VALUES(7,'Atlas','A',1,'then','then');
    INSERT INTO book_requests(id,book_id,user_id,source,created_at,withdrawn_at) VALUES(42,7,1,'direct','then','later');
  `);
  convertApplication(db);
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const check = () => {
    const book = repo.catalog.getBook(7)!;
    expect(book.title).toBe("Atlas");
    expect(repo.catalog.claims(book)).toEqual([]);
    for (const media of ["ebook","audio"] as const) expect(bookDemand(repo, book, media, true)).toBeFalsy();
    expect(repo.catalog.withdrawRequest(7, 1)).toBe(false);
  };
  check();
  expect(db.query("SELECT withdrawn_at FROM lifecycle_requests WHERE source='direct'").values()).toEqual([["later"]]);
  repo.catalog.recordRequest(7, 1);
  expect(repo.catalog.claims(repo.catalog.getBook(7)!)).toMatchObject([{ requestId:42, userId:1, source:"direct" }]);
  expectDemand(db,7,1);
  expect(repo.catalog.withdrawRequest(7,1)).toBe(true);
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
  const reopened = new BooksRepo(db);
  expect(bookDemand(reopened,book,"audio",true)).toBeFalsy();
  expect(bookDemand(reopened,book,"ebook",true)).toBeTruthy();
  expect(reopened.catalog.claims(book)).toEqual(claims);
  reopened.catalog.recordRequest(id,reader.id);
  expect(bookDemand(reopened,book,"audio",true)).toBeTruthy();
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

test("a direct request takes over a migrated adopted claim without replacing its identity", () => {
  using db = new Database(":memory:");
  migrate(db);
  const added = "2025-01-01T00:00:00.000Z";
  db.exec(`
    INSERT INTO users(id,provider,provider_user_id,username,is_admin,created_at,updated_at)
      VALUES(1,'local','owner','owner',1,'${added}','${added}');
    INSERT INTO books(id,title,author,added_at,updated_at)
      VALUES(7,'Adopted','A. Writer','${added}','${added}');
    INSERT INTO book_requests(id,book_id,user_id,source,created_at) VALUES(42,7,1,'adopted','${added}');
  `);
  convertApplication(db);
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const book = repo.catalog.getBook(7)!;
  expect(repo.catalog.claims(book)).toEqual([{ requestId: 42, source: "adopted", userId: 1, createdAt: added }]);
  const requested = "2026-01-01T00:00:00.000Z";
  repo.catalog.recordRequest(book.id, 1, requested);
  expect(repo.catalog.claims(book)).toEqual([{ requestId: 42, source: "direct", userId: 1, createdAt: requested }]);
  expectDemand(db, book.id, 1);
});

test("books keep other readers' demand, stop after the last withdrawal and can be requested again", () => {
  using db = new Database(":memory:");
  const { repo, reader } = fixture(db);
  const other = repo.identity.upsertUser({ provider: "local", providerUserId: "other", username: "other" });
  const book = repo.catalog.createBook({ title: "Imported", author: "A. Writer" });
  expectDemand(db, book.id, null);
  const claims = () => repo.catalog.claims(repo.catalog.getBook(book.id)!);
  repo.catalog.recordRequest(book.id, reader.id);
  expectDemand(db, book.id, reader.id);
  repo.catalog.recordRequest(book.id, other.id);
  expect(claims()).toHaveLength(2);
  expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(true);
  expect(repo.catalog.withdrawRequest(book.id, reader.id)).toBe(false);
  expectDemand(db, book.id, other.id);
  expect(repo.catalog.withdrawRequest(book.id, other.id)).toBe(true);
  expect(claims()).toEqual([]);
  expect(db.query("SELECT id FROM lifecycle_demands WHERE withdrawn_at IS NULL").all()).toEqual([]);

  const renewed = "2030-01-01T00:00:00.000Z";
  repo.catalog.recordRequest(book.id, reader.id, renewed);
  repo.catalog.recordRequest(book.id, reader.id, "2030-01-02T00:00:00.000Z");
  expect(claims()).toMatchObject([{ source: "direct", userId: reader.id, createdAt: renewed }]);
  expectDemand(db, book.id, reader.id);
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

test("withdrawal wakes only the last reader's transfer writer, not other observers of the torrent", () => {
  using db = new Database(":memory:");
  const { repo, reader } = fixture(db);
  const other = repo.identity.upsertUser({ provider: "local", providerUserId: "other", username: "other" });
  const bookId = repo.catalog.createBook({ title: "Shared", author: "A. Writer", addedByUserId: reader.id }).id;
  repo.catalog.recordRequest(bookId, other.id);
  const infoHash = "b".repeat(40);
  const release = repo.bookReleases.create({ bookId, provider: "fixture", title: "Shared", mediaType: "audio",
    infoHash, url: "fixture", status: "downloading" });
  const download = repo.createJob({ type: "download", bookId, releaseId: release.id, authorization: "request" });
  const observer = repo.createJob({ type: "item_lifecycle" });
  const park = (job: typeof download) => {
    const id = repo.getJobExecution(job.id)!.run_id;
    const claim = repo.operations.claim(job.type, { id, concurrency: 1, leaseMs: 30_000 })!;
    repo.operations.advance(claim, () => ({ to: "waiting", stage: "observe-transfer",
      deadline: Date.now() + 60_000, state: { source: "torrent:" + infoHash } }));
    return () => repo.operations.get(id)!;
  };
  const owner = park(download), unrelated = park(observer);
  const before = owner(), untouched = unrelated();
  expect(repo.catalog.withdrawRequest(bookId, reader.id)).toBe(true);
  expect(owner()).toEqual(before);
  expect(repo.catalog.withdrawRequest(bookId, other.id)).toBe(true);
  expect(owner().wake_seq).toBe(before.wake_seq + 1);
  expect(owner().due_ms).toBeLessThanOrEqual(Date.now());
  expect(unrelated()).toEqual(untouched);
  expect(repo.getJobStatus(download.id)).toBe("queued");
  repo.catalog.recordRequest(bookId,reader.id);
  expect(owner().wake_seq).toBe(before.wake_seq + 2);
  expect(unrelated()).toEqual(untouched);
});

test("a requested book keeps both format claims through download and ebook import", async () => {
  using db = new Database(":memory:");
  const { repo, reader } = fixture(db);
  const book = repo.catalog.createBook({ title: "The Atlas", author: "A. Writer", addedByUserId: reader.id });
  expectDemand(db, book.id, reader.id);
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "shared-demand-books-")));
  try {
    const settings = defaultSettings({ libraryRoot: root, agents: { apiKey: "" }, polling: { rtorrentMs: 500 } });
    repo.ensureSettings();
    configureDelivery(repo,[reader]);
    repo.updateSettings({...settings,notifications:repo.getSettings().notifications});
    const contents = "%PDF-1.4\nThe Atlas";
    const torrentBytes = bookTorrentMetainfo("atlas.pdf", contents);
    const { infoHash } = inspectMetainfo(torrentBytes);
    const offer = { provider: "fixture", providerGuid: "atlas", url: "https://fixture.invalid/atlas", infoHash };
    repo.registrationCache.put({ ...offer, key: torrentCacheKeyFor(offer), torrentBytes });
    const bookTorrentClient = new FakeBookTorrentClient(root, {
      contents: { [infoHash]: { "atlas.pdf": contents } }, completeAfterPolls: 1,
    });
    const ctx = { repo, getSettings: () => settings, bookTorrentClient, onLog() {} };
    const { jobId, release } = await runSnatch(repo, settings, {
      ...offer, bookId: book.id, mediaType: "ebook", title: "The Atlas PDF",
    }, { bookTorrentClient });
    expect(bookTorrentClient.resumes).toEqual([]);
    await drainDeliveries(repo,0);
    await processDownloadJob(ctx, repo.getJob(jobId!)!);
    expect((await drainDeliveries(repo,2)).emails).toEqual([{to:[addressFor(reader)],
      subject:"Available in Podible: The Atlas (ebook)",text:"The Atlas (ebook) is now available in Podible."}]);
    expect(bookTorrentClient.resumes).toEqual([infoHash]);
    expect(repo.listJobsByType("import")).toHaveLength(0);

    expect(bookTorrentClient.adds).toEqual([infoHash]);
    expect(db.query(`SELECT t.native_id,f.size_bytes FROM lifecycle_transfer_files x
      JOIN lifecycle_transfers t ON t.id=x.transfer_id JOIN lifecycle_files f ON f.id=x.file_id`).values())
      .toEqual([[infoHash,contents.length]]);
    expect(repo.bookReleases.get(release.id)?.status).toBe("imported");
    expect(db.query(`SELECT a.status,a.phase,m.item_id FROM lifecycle_acquisitions a
      JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id`).values())
      .toEqual([["finished", "imported", "ebook:" + book.id]]);
    const [asset] = repo.assets.listAssetsByBook(book.id);
    expect(await fs.readFile(repo.assets.getAssetFiles(asset!.id)[0]!.path, "utf8")).toBe(contents);
    expect(repo.catalog.claims(repo.catalog.getBook(book.id)!)).toMatchObject([{ userId: reader.id, source: "direct" }]);
    expectDemand(db, book.id, reader.id);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(repo.catalog.deleteBook(book.id)).toBe(true);
    expect(repo.bookTorrents.get(infoHash)).toMatchObject({ book_id:book.id,releaseIds: [] });
    expect(db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[infoHash]]);
    expect(db.query("SELECT * FROM lifecycle_acquisition_transfers").all()).toEqual([]);
    expect(db.query("SELECT * FROM lifecycle_transfer_files").all()).toEqual([]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});
