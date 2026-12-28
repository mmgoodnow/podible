import { expect, test } from "bun:test";
import { type Database } from "bun:sqlite";
import { openDatabase } from "../../src/db";
import { requests } from "../../src/db/lifecycle/demand";
import { testStores } from "../fixtures/stores";
import { videoTarget } from "../fixtures/current-inventory";

const work = {
  workId:"album:1",
  items:["one","two"].map(id => ({id,format:"album-track",policyKey:"original"})),
};

test("direct store requests cannot admit book or unregistered formats as album tracks", () => {
  using db = openDatabase(":memory:");
  const jobs = testStores(db).itemJobs;
  const before = snapshot(db);
  for (const format of ["audio","ebook","track"]) {
    const items = [work.items[0]!,{...work.items[1]!,format}];
    expect(()=>jobs.request(1,"album",{...work,items})).toThrow("Unregistered item format");
    expect(snapshot(db)).toEqual(before);
  }
});

test("exact submission shares a writer, not ownership, and retries do not add demand events", () => {
  using db = openDatabase(":memory:");
  const jobs = testStores(db).itemJobs;
  const first = jobs.request(1,"album",work);
  expect(first.acquisitionId).not.toBeNull();
  expect(jobs.request(1,"album",{...work,items:[...work.items].reverse()})).toEqual(first);
  expect(() => jobs.request(1,"other",work)).toThrow("Unsupported or ambiguous media family");
  const conflicting = {...work,items:work.items.map(item=>({...item,format:"track"}))};
  expect(() => jobs.request(1,"test",conflicting)).toThrow("Conflicting work identity");
  expect(() => jobs.request(1,"album",{...work,workId:"other"})).toThrow("Conflicting work identity");
  expect(() => jobs.change(first.requestId,2,"withdraw")).toThrow("Active request not found");
  const other = jobs.request(2,"album",work);
  expect(other.requestId).not.toBe(first.requestId);
  expect(other.acquisitionId).toBe(first.acquisitionId);
  expect(db.query("SELECT count(*) FROM lifecycle_events WHERE event='requested'").values()).toEqual([[4]]);
  jobs.change(first.requestId,1,"withdraw");
  const again = jobs.request(1,"album",work);
  expect(again.requestId).not.toBe(first.requestId);
  expect(again.acquisitionId).toBe(first.acquisitionId);
  expect(() => jobs.owned(first.requestId,1)).toThrow("Active request not found");
  expect(jobs.owned(other.requestId,2).itemIds).toEqual(["one","two"]);
});

function snapshot(db:Database) {
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  return Object.fromEntries(["lifecycle_works","lifecycle_items","lifecycle_requests","lifecycle_request_items",
    "lifecycle_events","lifecycle_acquisitions","operations","tv_target_keys","tv_request_keys","lifecycle_tv_items"]
    .map(table => [table,db.query("SELECT * FROM "+table).all()]));
}

test("admission requires the authenticated owner and complete persisted membership", () => {
  using db = openDatabase(":memory:");
  const jobs = testStores(db).itemJobs;
  const before = snapshot(db);
  db.exec(`CREATE TRIGGER change_owner AFTER INSERT ON lifecycle_requests
    BEGIN UPDATE lifecycle_requests SET user_id=2 WHERE id=NEW.id; END`);
  expect(() => jobs.request(1,"album",work)).toThrow("Active request not found");
  expect(snapshot(db)).toEqual(before);
  db.exec(`DROP TRIGGER change_owner;
    CREATE TRIGGER lose_member AFTER INSERT ON lifecycle_request_items WHEN NEW.item_id='two'
    BEGIN DELETE FROM lifecycle_request_items WHERE id=NEW.id AND item_id='one'; END`);
  expect(() => jobs.request(1,"album",work)).toThrow("Conflicting request membership");
  expect(snapshot(db)).toEqual(before);
});

test("failed operation admission rolls back the new claim, events and reservation", () => {
  using db = openDatabase(":memory:");
  const jobs = testStores(db).itemJobs;
  db.exec(`CREATE TRIGGER fail_writer BEFORE INSERT ON operations WHEN NEW.kind='acquisition'
    AND EXISTS(SELECT 1 FROM lifecycle_acquisitions) AND EXISTS(SELECT 1 FROM lifecycle_requests)
    BEGIN SELECT RAISE(ABORT,'writer rejected'); END`);
  const before = snapshot(db);
  expect(() => jobs.request(1,"album",work)).toThrow("writer rejected");
  expect(snapshot(db)).toEqual(before);
});

function show(db:Database) {
  db.exec(`
    INSERT INTO users(id,provider,provider_user_id,username,created_at,updated_at)
      VALUES(1,'local','reader','reader','now','now');
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(7,'show','{}','now');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(21,'a','{}','now'),(22,'b','{}','now');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(7,21),(7,22);
  `);
  videoTarget(db,"tv",7,10,"hd");
}

const claim = { family:"tv", userId:1, scopeId:10, requestKey:"origin", source:"seerr",
  episodeIds:[21], at:"2026-01-01T00:00:00Z" } as const;

test("Seerr extension records new membership without resurrecting a withdrawn request", () => {
  using db = openDatabase(":memory:");
  show(db);
  db.transaction(() => {
    const demand = requests(db);
    const id = demand.request(claim);
    const withdrawn = "2026-02-01T00:00:00Z";
    demand.withdraw("tv",id,withdrawn);
    demand.extendTv(id,[21,22]);
    demand.extendTv(id,[22]);
    const rows = () => db.query<{item_id:string;created_at:string;withdrawn_at:string|null},[string]>(
      "SELECT item_id,created_at,withdrawn_at FROM lifecycle_demands WHERE id=? ORDER BY item_id")
      .all("tv:"+id).map(row => [row.item_id,row.created_at,row.withdrawn_at]);
    expect(rows()).toEqual([["tv:10:21",claim.at,withdrawn],["tv:10:22",claim.at,withdrawn]]);
    expect(db.query("SELECT item_id FROM lifecycle_events WHERE event='extended'").values()).toEqual([["tv:10:22"]]);
    const at = "2026-03-01T00:00:00Z";
    expect(demand.request({...claim,at})).toBe(id);
    expect(rows()).toEqual([["tv:10:21",at,null],["tv:10:22",at,null]]);
  })();
});

test("a failed TV projection rolls back the public key and claim even when its caller catches the failure", () => {
  using db = openDatabase(":memory:");
  show(db);
  const before = snapshot(db);
  db.transaction(() => {
    expect(() => requests(db).request({...claim,episodeIds:[21,99]})).toThrow(/FOREIGN KEY/);
    expect(snapshot(db)).toEqual(before);
  })();
});
