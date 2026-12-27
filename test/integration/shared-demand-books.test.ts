import { forQueueBookSelection } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { configureDelivery, drainDeliveries, addressFor } from "../fixtures/notifications";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { bridge, previousBook } from "../fixtures/application";
import { openDatabase, initializeApplication } from "../../src/db";
import { queueBookSelection } from "../../src/media/book-selection";
import { threeVolumes } from "../fixtures/three-volumes";
import { inspectMetainfo } from "../../src/media/metainfo";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { scopes } from "../../src/runtime/persistence/engine-feed-targets";
import { bookTorrentMetainfo, FakeBookTorrentClient } from "../mocks/book-torrent";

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
  const {id,reader,requestId} = previousBook(file,"withdraw");
  bridge(file);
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

test("withdrawal resumes a failed multipart writer once to settle all sources", async () => {
  using f = threeVolumes();
  const writer = await f.automatic();
  const id = f.op(0).id;
  f.signal(0);
  const claim = f.repo.operations.claim("acquire",{id,concurrency:1,leaseMs:30_000})!;
  expect(f.repo.operations.advance(claim,()=>({to:"retry",at:Date.now(),limit:1,reason:"offline"}))).toBe("failed");
  f.reopen();
  expect(f.withdraw()).toBe(true);
  expect(f.repo.jobs.getJobStatus(writer)).toBe("queued");
  f.reopen();
  expect(await f.tick()).toBe(true);
  expect(f.repo.jobs.getJobStatus(writer)).toBe("cancelled");
  expect(f.repo.bookReleases.forBook(f.book.id).map(r=>r.status)).toEqual(["cancelled","cancelled","cancelled"]);
  expect(f.client.adds).toEqual(f.hashes);
  expect(f.client.controls).toEqual([]);
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
});

test("withdrawal wakes only the last reader's transfer writer, not other observers of the torrent", async () => {
  using f=threeVolumes();
  const {repo,reader,book:{id:bookId}}=f;
  const other = repo.identity.upsertUser({ provider:"local",providerUserId:"other",username:"other" });
  repo.catalog.recordRequest(bookId, other.id);
  const writer = await f.automatic();
  const owner = () => f.op(0);
  const observer = repo.itemJobs.request(other.id, "album", {
    workId: "album:observer", items: [{ id: "album:observer:track", format: "album-track", policyKey: "standard" }],
  });
  const id = repo.jobs.getJobExecution(observer.jobId!)!.run_id;
  const claim = repo.operations.claim("item_lifecycle",{id,concurrency:1,leaseMs:30_000})!;
  repo.operations.advance(claim,()=>({to:"waiting",stage:"observe-transfer",
    deadline:Date.now()+60_000,state:JSON.parse(owner().state_json!)}));
  const unrelated = () => repo.operations.get(id)!;
  const before = owner(), untouched = unrelated();
  expect(repo.catalog.withdrawRequest(bookId, reader.id)).toBe(true);
  expect(owner()).toEqual(before);
  expect(repo.catalog.withdrawRequest(bookId, other.id)).toBe(true);
  expect(owner().wake_seq).toBe(before.wake_seq + 1);
  expect(owner().due_ms).toBeLessThanOrEqual(Date.now());
  expect(unrelated()).toEqual(untouched);
  expect(repo.jobs.getJobStatus(writer)).toBe("queued");
  repo.catalog.recordRequest(bookId,reader.id);
  expect(repo.operations.get(repo.jobs.getJobExecution(writer)!.run_id)?.due_ms).toBeLessThanOrEqual(Date.now());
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
    repo.settings.ensureSettings();
    configureDelivery(repo,[reader]);
    repo.settings.updateSettings({...settings,notifications:repo.settings.ensureSettings().notifications});
    const contents = "%PDF-1.4\nThe Atlas";
    const torrentBytes = bookTorrentMetainfo("atlas.pdf", contents);
    const { infoHash } = inspectMetainfo(torrentBytes);
    const offer = { provider: "fixture", providerGuid: "atlas", url: "https://fixture.invalid/atlas", infoHash };
    repo.registrationCache.put({ ...offer, key: torrentCacheKeyFor(offer), torrentBytes });
    const bookTorrentClient = new FakeBookTorrentClient(root, {
      contents: { [infoHash]: { "atlas.pdf": contents } }, completeAfterPolls: 1,
    });
    const ctx = { db: repo.db, getSettings: () => settings, bookTorrentClient, onLog() {} };
    const {jobId} = queueBookSelection(forQueueBookSelection(repo),{bookId:book.id,mediaType:"ebook",
      parts:[{...offer,guid:offer.providerGuid,mediaType:"ebook",title:"The Atlas PDF"}]});
    expect(bookTorrentClient.resumes).toEqual([]);
    await drainDeliveries(repo,0);
    const tick=operationDispatcher({...ctx,downloadNetworkAvailable:async()=>true});
    expect(await tick()).toBe(true);
    expect(repo.operations.signalTransfers("torrent:"+infoHash)).toBe(1);
    expect(await tick()).toBe(true);
    expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect((await drainDeliveries(repo,2)).emails).toEqual([{to:[addressFor(reader)],
      subject:"Available in Podible: The Atlas (ebook)",text:"The Atlas (ebook) is now available in Podible."}]);
    expect(bookTorrentClient.resumes).toEqual([infoHash]);
    expect(repo.jobs.listJobsByType("import")).toHaveLength(0);

    expect(bookTorrentClient.adds).toEqual([infoHash]);
    expect(db.query(`SELECT t.native_id,f.size_bytes FROM lifecycle_transfer_files x
      JOIN lifecycle_transfers t ON t.id=x.transfer_id JOIN lifecycle_files f ON f.id=x.file_id`).values())
      .toEqual([[infoHash,contents.length]]);
    expect(repo.bookReleases.byInfoHash(infoHash)?.status).toBe("imported");
    expect(db.query<{id:string;status:string;phase:string|null;item_id:string},[]>(
      `SELECT a.id,a.status,a.phase,m.item_id FROM lifecycle_acquisitions a
       JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id ORDER BY a.id`).all()).toEqual([
      {id:"discovery:"+jobId,status:"finished",phase:null,item_id:"ebook:"+book.id},
    ]);
    expect(db.query("SELECT release_id,acquisition_id,part,phase FROM lifecycle_release_sources").values())
      .toEqual([["book:"+repo.bookReleases.byInfoHash(infoHash)!.id,"discovery:"+jobId,0,"imported"]]);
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
