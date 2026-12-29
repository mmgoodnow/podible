import { registrationRetirement } from "../../src/db/lifecycle/registration-sweep";
import { executeRetirement } from "@podible/engine/retirement";
import { Database } from "bun:sqlite";
import { openDatabase } from "../../src/db";
import { expect, test } from "bun:test";
import { assertNoRetirement, type RetirementStore } from "@podible/lifecycle/retirement";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { damageOrigin } from "../fixtures/origin-damage";
import { InventoryStore, AttemptStore, DemandStore, LifecycleStore, VersionStore } from "@podible/lifecycle/store";

const workId = "work";
const authorize = () => ({registration:"a".repeat(64),trackers:"b".repeat(64),seedSeconds:30*86400,announcedAt:[100]});
const item = (id: string) => ({ id,format: "unit",policyKey: id });
const request = { id: "request",userId: 1,workId,family: "fixture",items: [item("a"),item("b")] };
const registration = (id: string) => ({ id,clientId: "client",nativeId: "native:" + id });
const attachment = (acquisitionId: string, id: string) => ({
  acquisitionId,transfer: registration(id),release: { id,provider: "fixture",externalId: id },
});

function dispatch(store:RetirementStore,work:string,id:string,op:string,at:string) {
  const turn = store.removal(work,registration(id),op,() => at);
  const intent = turn.prior ?? turn.plan(authorize(),"d".repeat(64));
  if (!intent || intent.phase === "retired") return false;
  return turn.advance(intent,"dispatching","send",authorize(),!turn.prior).phase === "dispatching";
}

async function settle(store:RetirementStore,work:string,id:string,op:string,at:string) {
  const {prior,advance} = store.removal(work,registration(id),op,() => at);
  return (await executeRetirement({prior,advance,active(){},async observe(){ return {kind:"absent"}; }})).status;
}

function fixture(reuse = false) {
  const db = openDatabase(":memory:");
  const store = new LifecycleStore(db,() => "2000-01-01T00:00:00.000Z");
  store.request(request);
  const itemIds = ["a","b"];
  store.begin({ id: "attempt",reason: "initial",itemIds });
  store.attach(attachment("attempt","alternative"));
  store.attach(attachment("attempt","source"));
  store.stage({ acquisitionId: "attempt",transferId: "source",releaseId: "source",versionId: "pack",
    items: itemIds.map(itemId => ({ itemId,files: [{ id: itemId,path: itemId,sizeBytes: 1 }] })) });
  store.activate("pack",itemIds);
  if (reuse) {
    new AttemptStore(db).start({ id: "reuse",reason: "reuse",itemIds,createdAt:"then" });
    store.attach(attachment("reuse","seed"));
    db.transaction(()=>new InventoryStore(db).recordSeed("seed",1,"acquisition:reuse",new Date().toISOString(),
      itemIds.map(id=>({key:"file:"+id,id,mayArriveLater:false})),"reuse"))();
    store.exhausted("reuse");
  }
  store.withdraw(request.id,request.userId);
  return db;
}

test("mode requires unambiguous file evidence, not attachment alone", () => {
  using db = fixture(true);
  const store = registrationRetirement(db);
  expect(store.seedOnly("seed")).toBe(true);
  expect(store.seedOnly("source")).toBe(false);
  expect(() => store.seedOnly("alternative")).toThrow("Ambiguous registration mode");
});

test.each(["source","seed"])("a pending origin naming the %s protects both sides of a shared file", id => {
  using db = fixture(true);
  const store = registrationRetirement(db);
  expect(store.candidates(workId)).toHaveLength(2);
  db.run("INSERT INTO lifecycle_versions(id,created_at) VALUES('pending','now')");
  db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES('pending','client',?)",
    [registration(id).nativeId]);
  expect(store.candidates(workId)).toEqual([]);
  for (const key of ["source","seed"]) expect(dispatch(store,workId,key,"op","1")).toBe(false);
  assertNoRetirement(db,["a","b"]);
  db.run("DELETE FROM lifecycle_origin_holds WHERE version_id='pending'");
  expect(store.candidates(workId)).toHaveLength(2);
});

test("claim is exclusive, survives restart and retires the registration without changing files or selections", async () => {
  using db = fixture();
  const store = registrationRetirement(db);
  expect(store.candidates(workId)).toEqual([registration("source")]);
  expect(dispatch(store,workId,"alternative","op","1")).toBe(false);
  expect(dispatch(store,"other","source","op","1")).toBe(false);
  expect(await settle(store,workId,"source","op","1")).toBe("blocked");
  expect(dispatch(store,workId,"source","op","1")).toBe(true);
  using reopened = Database.deserialize(db.serialize());
  reopened.exec("PRAGMA foreign_keys=ON");
  const restart = registrationRetirement(reopened);
  expect(restart.candidates(workId)).toEqual([registration("source")]);
  expect(dispatch(restart,workId,"source","other","2")).toBe(false);
  expect(dispatch(restart,workId,"source","op","2")).toBe(true);
  expect(await settle(restart,workId,"source","other","2")).toBe("blocked");
  expect(await settle(restart,"other","source","op","2")).toBe("blocked");
  const foreign = restart.removal("other",registration("source"),"op");
  const actual = restart.removal(workId,registration("source"),"op").prior!;
  expect(() => foreign.advance(actual,"retired","absent")).toThrow(/identity/);
  for (const id of ["a","b"]) expect(() => assertNoRetirement(reopened,[id])).toThrow(/retirement/);
  assertNoRetirement(reopened,["unrelated"]);
  expect(await settle(restart,workId,"source","op","3")).toBe("retired");
  expect(await settle(restart,workId,"source","op","4")).toBe("retired");
  assertNoRetirement(reopened,["a","b"]);
  expect(restart.candidates(workId)).toEqual([]);
  expect(dispatch(restart,workId,"source","op","5")).toBe(false);
  const lifecycle = new LifecycleStore(reopened);
  for (const id of ["a","b"]) {
    expect(lifecycle.item(id).active).toBe("pack");
    expect(lifecycle.history(id).filter(e => e.event.startsWith("retir")).map(e => [e.event,e.occurred_at]))
      .toEqual([["retiring","1"],["retired","3"]]);
  }
  expect(reopened.query("SELECT file_id FROM lifecycle_transfer_files ORDER BY file_id").values()).toEqual([["a"],["b"]]);
  expect(reopened.query("SELECT id FROM lifecycle_files ORDER BY id").values()).toEqual([["a"],["b"]]);
});

test("the whole pack shares one dispatch record even if activity history is unavailable", async () => {
  using db = fixture();
  const store = registrationRetirement(db);
  expect(dispatch(store,workId,"source","op","1")).toBe(true);
  expect(db.query("SELECT key=json_extract(value_json,'$.operationId') FROM lifecycle_removals").values()).toEqual([[1]]);
  db.exec("DELETE FROM lifecycle_events");
  using reopened = Database.deserialize(db.serialize());
  const restart = registrationRetirement(reopened);
  expect(restart.pending(workId,"op")).toEqual([registration("source")]);
  expect(() => assertNoRetirement(reopened,["b"])).toThrow(/retirement/);
  expect(dispatch(restart,workId,"source","new","2")).toBe(false);
  expect(await settle(restart,workId,"source","op","2")).toBe("retired");
  reopened.exec("DELETE FROM lifecycle_events");
  expect(restart.candidates(workId)).toEqual([]);
});

test.each(["missing","changed"])("a %s daemon digest cannot reconcile a dispatched item removal", damage => {
  using db = fixture();
  expect(dispatch(registrationRetirement(db),workId,"source","op","1")).toBe(true);
  using copy = Database.deserialize(db.serialize());
  const update = damage === "missing"
    ? copy.run("UPDATE lifecycle_removals SET value_json=json_remove(value_json,'$.daemonIdentityDigest')")
    : copy.run("UPDATE lifecycle_removals SET value_json=json_set(value_json,'$.daemonIdentityDigest',?)",["f".repeat(64)]);
  expect(update.changes).toBe(1);
  expect(() => registrationRetirement(copy).pending(workId,"op"))
    .toThrow(damage === "missing" ? /daemonIdentityDigest/ : /retirement/i);
  expect(new RegistrationJournal(copy).state({clientId:"client",infoHash:"native:source"}))
    .toMatchObject({retired:false,claim:{generation:1}});
});

test.each(["bindingDigest","configurationDigest","consumerRevision"])(
  "item retirement keeps the registration fenced on a changed %s after restart", async field => {
    using db = fixture();
    expect(dispatch(registrationRetirement(db),workId,"source","op","1")).toBe(true);
    using copy = Database.deserialize(db.serialize());
    expect(copy.run("UPDATE lifecycle_admissions SET value_json=json_set(value_json,?,?)",
      ["$.claim."+field,"f".repeat(64)]).changes).toBe(1);
    const restart = registrationRetirement(copy);
    await expect(settle(restart,workId,"source","op","2")).rejects.toThrow(/retirement/i);
    const journal = new RegistrationJournal(copy);
    expect(journal.state({clientId:"client",infoHash:"native:source"})).toMatchObject({
      retired:false,claim:{generation:1},
    });
    expect(copy.query("SELECT * FROM lifecycle_events WHERE event='retired'").all()).toEqual([]);
  });

test("pending item removals do not spend the maintenance admission budget", () => {
  using db = fixture();
  const journal = new RegistrationJournal(db);
  db.transaction(() => {
    for (let i=0;i<10;i++) {
      journal.claim({clientId:"client",infoHash:String(i)},{
        operationId:i<5 ? "item:" + String(i).repeat(64) : crypto.randomUUID(),
        bindingDigest:"a",configurationDigest:"b",consumerRevision:"c",
      });
    }
    expect(() => journal.claim({clientId:"client",infoHash:"extra"},{
      operationId:crypto.randomUUID(),bindingDigest:"a",configurationDigest:"b",consumerRevision:"c",
    })).toThrow("budget");
  })();
  expect(journal.pending()).toHaveLength(10);
});

test("renewal cannot reactivate a retiring item omitted from the new coverage", async () => {
  using db = fixture();
  const retirement = registrationRetirement(db);
  const demand = new DemandStore(db);
  expect(dispatch(retirement,workId,"source","op","1")).toBe(true);
  const renewal = { ...request,source:"direct",items:[item("extra")] };
  expect(() => demand.request(renewal,"2","renew")).toThrow(/retirement/);
  expect(new LifecycleStore(db).item("a").claims).toBe(0);
  expect(await settle(retirement,workId,"source","op","3")).toBe("retired");
  demand.request(renewal,"4","renew");
  for (const id of ["a","b","extra"]) expect(new LifecycleStore(db).item(id).claims).toBe(1);
});

test("pending recovers only the exact operation after restart, even when eligibility has changed", async () => {
  using db = fixture(true);
  const store = registrationRetirement(db);
  expect(store.pending(workId,"op")).toEqual([]);
  expect(dispatch(store,workId,"source","op","1")).toBe(true);
  expect(dispatch(store,workId,"seed","op:2","1")).toBe(true);
  using reopened = Database.deserialize(db.serialize());
  reopened.exec("PRAGMA foreign_keys=ON");
  const restart = registrationRetirement(reopened);
  new AttemptStore(reopened).start({ id: "later",reason: "recovery",createdAt: "2",itemIds: ["b"] });
  expect(restart.candidates(workId)).toEqual([]);
  expect(restart.pending("other","op")).toEqual([]);
  expect(restart.pending(workId,"op")).toEqual([registration("source")]);
  expect(restart.pending(workId,"op:2")).toEqual([registration("seed")]);
  expect(await settle(restart,workId,"source","op","3")).toBe("retired");
  expect(restart.pending(workId,"op")).toEqual([]);
  expect(restart.pending(workId,"op:2")).toEqual([registration("seed")]);
  expect(await settle(restart,workId,"seed","op:2","4")).toBe("retired");
  expect(restart.pending(workId,"op:2")).toEqual([]);
  assertNoRetirement(reopened,["a","b"]);
});

test("cross-seeds have independent fences, including within one operation", async () => {
  using db = fixture(true);
  const store = registrationRetirement(db);
  expect(store.candidates(workId)).toEqual([registration("seed"),registration("source")]);
  for (const id of ["source","seed"]) expect(dispatch(store,workId,id,"same","1")).toBe(true);
  expect(store.pending(workId,"same")).toEqual([registration("seed"),registration("source")]);
  expect(await settle(store,workId,"seed","same","2")).toBe("retired");
  expect(store.pending(workId,"same")).toEqual([registration("source")]);
  expect(store.candidates(workId)).toEqual([registration("source")]);
  expect(() => assertNoRetirement(db,["unrelated","b"])).toThrow(/retirement/);
  expect(await settle(store,workId,"source","same","3")).toBe("retired");
  assertNoRetirement(db,["a","b"]);
  expect(store.candidates(workId)).toEqual([]);
  expect(db.query("SELECT count(*) FROM lifecycle_transfer_files").values()).toEqual([[4]]);
});

test("recheck sibling policy demand, even if evicted, and fence all shared items", async () => {
  using db = fixture(true);
  const store = registrationRetirement(db);
  const lifecycle = new LifecycleStore(db);
  expect(store.candidates(workId)).toHaveLength(2);
  lifecycle.request({ ...request,id: "later",items: [item("sibling")] });
  db.transaction(() => new VersionStore(db).share("pack","b","sibling"))();
  db.exec("INSERT INTO retention_resources VALUES('item','sibling','evicted','unknown',1,'now')");
  expect(dispatch(store,workId,"source","op","1")).toBe(false);
  expect(store.candidates(workId)).toEqual([]);
  lifecycle.withdraw("later",1);
  expect(dispatch(store,workId,"source","op","2")).toBe(false);
  db.run("UPDATE lifecycle_requests SET withdrawn_at='2000-01-01T00:00:00.000Z' WHERE id='later'");
  expect(dispatch(store,workId,"source","op","2")).toBe(true);
  expect(() => assertNoRetirement(db,["sibling"])).toThrow(/retirement/);
  expect(await settle(store,workId,"source","op","3")).toBe("retired");
  assertNoRetirement(db,["sibling"]);
});

test("a batch still holds the source and every sibling seed if its staged selection is lost", () => {
  using db = fixture(true);
  const store = registrationRetirement(db);
  expect(store.candidates(workId)).toHaveLength(2);
  db.transaction(() => {
    const versions = new VersionStore(db);
    versions.ensureScope("second-policy");
    versions.begin("second-policy",0,"now","pack",["b"]);
  })();
  db.exec("DELETE FROM lifecycle_publications WHERE status='staged'");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(store.candidates(workId)).toEqual([]);
  expect(dispatch(store,workId,"source","op","4")).toBe(false);
});

test("other open attempts and staged selections block the pack until cleared", () => {
  using db = fixture();
  const store = registrationRetirement(db);
  const attempts = new AttemptStore(db);
  attempts.start({ id: "new",reason: "upgrade",createdAt: "1",itemIds: ["b"] });
  expect(dispatch(store,workId,"source","op","2")).toBe(false);
  attempts.finish("new","3","cancelled");
  db.transaction(() => {
    const versions = new VersionStore(db);
    versions.ensureScope("pending");
    versions.begin("pending",0,"now","pack",["b"]);
  })();
  expect(store.candidates(workId)).toEqual([]);
  db.transaction(() => new VersionStore(db).clear("pending","pack"))();
  expect(dispatch(store,workId,"source","op","4")).toBe(true);
});

for (const [reason,sql] of Object.entries({
  "lost viewer": "DELETE FROM lifecycle_request_items WHERE item_id='a'",
  "unproven consumers": "UPDATE lifecycle_transfers SET consumer_manifest=NULL WHERE id='source'",
  "missing reservation": "UPDATE lifecycle_acquisition_items SET reserved=0 WHERE item_id='a'",
  "unresolved identity": "INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES('pack',NULL,NULL)",
  "missing origin": "DELETE FROM lifecycle_version_origins",
  "missing transfer": "UPDATE lifecycle_version_origins SET transfer_id='missing'",
  "missing release pin": "UPDATE lifecycle_version_origins SET release_id='missing'",
  "crossed transfer": "UPDATE lifecycle_version_origins SET transfer_id='alternative'",
  "partial mapping": "DELETE FROM lifecycle_file_sources WHERE item_id='b'",
  "missing pack file": "DELETE FROM lifecycle_version_files WHERE item_id='b'",
  "dangling inventory reference": "PRAGMA foreign_keys=OFF; DELETE FROM lifecycle_files WHERE id='b'; PRAGMA foreign_keys=ON",
  "partial reuse": "DELETE FROM lifecycle_seed_files WHERE file_id='b'",
  "unproven sibling of the source": "INSERT INTO lifecycle_items VALUES('c','work','unit','c'); INSERT INTO lifecycle_acquisition_items VALUES('attempt','c',0)",
  "cancelled owner": "UPDATE lifecycle_acquisitions SET status='cancelled' WHERE id='attempt'",
  "unowned seed": "INSERT INTO lifecycle_seed_files(transfer_id,file_id,acquisition_id) VALUES('seed','a',NULL)",
  "outstanding seed file": `INSERT INTO lifecycle_seed_files(transfer_id,operation_id,seeded_at,source_key,registration_no,pending_file)
    VALUES('seed','extra','then','missing',1,'missing')`,
  "foreign sibling": "INSERT INTO lifecycle_works VALUES('foreign','fixture'); UPDATE lifecycle_items SET work_id='foreign' WHERE id='b'",
})) {
  test("rejects " + reason + " at claim time", () => {
    using db = fixture(true);
    const store = registrationRetirement(db);
    expect(store.candidates(workId)).toHaveLength(2);
    if (sql.startsWith("UPDATE lifecycle_version_origins")) damageOrigin(db,sql);
    else db.exec(sql);
    expect(store.candidates(workId)).toEqual([]);
    for (const id of ["source","seed"]) expect(dispatch(store,workId,id,"op","1")).toBe(false);
    assertNoRetirement(db,["a","b"]);
  });
}

test("lease checks and per-item write failures leave no partial transition", async () => {
  using db = fixture();
  const stale = registrationRetirement(db,() => {
    expect(db.inTransaction).toBe(true);
    throw new Error("lost lease");
  });
  expect(() => dispatch(stale,workId,"source","op","1")).toThrow("lost lease");
  const store = registrationRetirement(db);
  db.exec(`CREATE TRIGGER interrupt BEFORE INSERT ON lifecycle_events
    WHEN NEW.item_id='b' BEGIN SELECT RAISE(ABORT,'interrupted'); END`);
  expect(() => dispatch(store,workId,"source","op","1")).toThrow("interrupted");
  assertNoRetirement(db,["a","b"]);
  db.exec("DROP TRIGGER interrupt");
  expect(dispatch(store,workId,"source","op","2")).toBe(true);
  await expect(settle(stale,workId,"source","op","3")).rejects.toThrow("lost lease");
  expect(() => assertNoRetirement(db,["a"])).toThrow(/retirement/);
  expect(await settle(store,workId,"source","op","4")).toBe("retired");
  assertNoRetirement(db,["a","b"]);
});
