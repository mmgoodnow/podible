import { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";
import { expect, test } from "bun:test";
import { assertNoRetirement, importItemRetirements, RetirementStore } from "@podible/lifecycle/retirement";
import { installLifecycle } from "@podible/lifecycle/schema";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { upgradeInstallation } from "../../src/db/lifecycle/upgrade";
import { AttemptStore, DemandStore, LifecycleStore, VersionStore } from "@podible/lifecycle/store";

const workId = "work";
const authorize = () => ({registration:"a".repeat(64),trackers:"b".repeat(64),seedSeconds:30*86400,announcedAt:[100]});
const item = (id: string) => ({ id,format: "unit",policyKey: id });
const request = { id: "request",userId: 1,workId,family: "fixture",items: [item("a"),item("b")] };
const registration = (id: string) => ({ id,clientId: "client",nativeId: "native:" + id });
const attachment = (acquisitionId: string, id: string) => ({
  acquisitionId,transfer: registration(id),release: { id,provider: "fixture",externalId: id },
});

function fixture(reuse = false) {
  const db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  installLifecycle(db);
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
    store.begin({ id: "reuse",reason: "reuse",itemIds });
    store.attach(attachment("reuse","seed"));
    store.reuse("reuse","seed",itemIds);
  }
  store.withdraw(request.id,request.userId);
  return db;
}

test("mode requires unambiguous file evidence, not attachment alone", () => {
  using db = fixture(true);
  const store = new RetirementStore(db);
  expect(store.seedOnly("seed")).toBe(true);
  expect(store.seedOnly("source")).toBe(false);
  expect(() => store.seedOnly("alternative")).toThrow("Ambiguous registration mode");
});

test.each(["source","seed"])("a pending origin naming the %s protects both sides of a shared file", id => {
  using db = fixture(true);
  const store = new RetirementStore(db);
  expect(store.candidates(workId)).toHaveLength(2);
  db.run("INSERT INTO lifecycle_versions(id,created_at) VALUES('pending','now')");
  db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES('pending','client',?)",
    [registration(id).nativeId]);
  expect(store.candidates(workId)).toEqual([]);
  for (const key of ["source","seed"]) expect(store.claim(workId,key,"op","1",authorize)).toBe(false);
  assertNoRetirement(db,["a","b"]);
  db.run("DELETE FROM lifecycle_origin_holds WHERE version_id='pending'");
  expect(store.candidates(workId)).toHaveLength(2);
});

test("claim is exclusive, survives restart and retires the registration without changing files or selections", () => {
  using db = fixture();
  const store = new RetirementStore(db);
  expect(store.candidates(workId)).toEqual([registration("source")]);
  expect(store.claim(workId,"alternative","op","1",authorize)).toBe(false);
  expect(store.claim("other","source","op","1",authorize)).toBe(false);
  expect(() => store.finish(workId,"source","op","1")).toThrow(/claim/);
  expect(store.claim(workId,"source","op","1",authorize)).toBe(true);
  using reopened = Database.deserialize(db.serialize());
  reopened.exec("PRAGMA foreign_keys=ON");
  const restart = new RetirementStore(reopened);
  expect(restart.candidates(workId)).toEqual([registration("source")]);
  expect(restart.claim(workId,"source","other","2",authorize)).toBe(false);
  expect(restart.claim(workId,"source","op","2",authorize)).toBe(true);
  expect(() => restart.finish(workId,"source","other","2")).toThrow(/claim/);
  expect(() => restart.finish("other","source","op","2")).toThrow(/claim/);
  for (const id of ["a","b"]) expect(() => assertNoRetirement(reopened,[id])).toThrow(/retirement/);
  assertNoRetirement(reopened,["unrelated"]);
  restart.finish(workId,"source","op","3");
  restart.finish(workId,"source","op","4");
  assertNoRetirement(reopened,["a","b"]);
  expect(restart.candidates(workId)).toEqual([]);
  expect(restart.claim(workId,"source","op","5",authorize)).toBe(false);
  const lifecycle = new LifecycleStore(reopened);
  for (const id of ["a","b"]) {
    expect(lifecycle.item(id).active).toBe("pack");
    expect(lifecycle.history(id).filter(e => e.event.startsWith("retir")).map(e => [e.event,e.occurred_at]))
      .toEqual([["retiring","1"],["retired","3"]]);
  }
  expect(reopened.query("SELECT file_id FROM lifecycle_transfer_files ORDER BY file_id").values()).toEqual([["a"],["b"]]);
  expect(reopened.query("SELECT id FROM lifecycle_files ORDER BY id").values()).toEqual([["a"],["b"]]);
});

function historicalClaim(db: Database, transferId = "source", finished = false) {
  const intent = JSON.stringify({workId,transferId,operationId:"op"});
  for (const id of ["a","b"]) {
    db.run("INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,'retiring',?,'1'),(?,'removal-proof',?,'1')",
      [id,intent,id,JSON.stringify({intent,...authorize()})]);
    if (finished) db.run("INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,'retired',?,'2')",[id,intent]);
  }
}

test.each(["missing","different"])("cannot repeat a removal with %s evidence for another item in the pack", fault => {
  using db = fixture();
  const store = new RetirementStore(db);
  historicalClaim(db);
  const mutation = fault === "missing" ? "DELETE FROM lifecycle_events" :
    "UPDATE lifecycle_events SET reference=json_set(reference,'$.seedSeconds',1)";
  expect(db.run(mutation+" WHERE item_id='b' AND event='removal-proof'").changes).toBe(1);
  db.transaction(() => importItemRetirements(db))();
  expect(store.claim(workId,"source","op","2",authorize)).toBe(false);
  expect(() => assertNoRetirement(db,["a","b"])).toThrow(/retirement/);
  // Reconciling confirmed absence is still possible without another command.
  store.finish(workId,"source","op","3");
  assertNoRetirement(db,["a","b"]);
});

function installApplication(db: Database, revision: number) {
  db.exec(readFileSync(new URL("../../src/db/catalog.sql",import.meta.url),"utf8"));
  db.exec("CREATE TABLE lifecycle_installation(revision INTEGER NOT NULL)");
  db.run("INSERT INTO lifecycle_installation VALUES(?)",[revision]);
}

test("revision 15 recovery keeps pending and retired registrations distinct and resumes the recorded proof", () => {
  using db = fixture(true);
  historicalClaim(db);
  historicalClaim(db,"seed",true);
  installApplication(db,15);
  upgradeInstallation(db);
  using reopened = Database.deserialize(db.serialize());
  upgradeInstallation(reopened);
  const store = new RetirementStore(reopened);
  expect(store.pending(workId,"op")).toEqual([registration("source")]);
  expect(store.candidates(workId)).toEqual([registration("source")]);
  expect(store.claim(workId,"source","op","3",prior => {
    expect(prior).toEqual(authorize());
    return prior;
  })).toBe(true);
  store.finish(workId,"source","op","4");
  expect(store.candidates(workId)).toEqual([]);
  expect(reopened.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("revision 16 drops only projections and never reimports an in-flight retirement", () => {
  using db = fixture();
  const store = new RetirementStore(db);
  expect(store.claim(workId,"source","op","1",authorize)).toBe(true);
  installApplication(db,16);
  db.exec(`
    CREATE VIEW movie_version_files AS SELECT * FROM lifecycle_version_files;
    CREATE VIEW tv_version_files AS SELECT * FROM lifecycle_version_files;
    CREATE VIEW tv_version_file_episodes AS SELECT * FROM lifecycle_version_files;
    CREATE TRIGGER stop_upgrade BEFORE UPDATE ON lifecycle_installation
      BEGIN SELECT RAISE(ABORT,'interrupt'); END;`);
  const views = () => db.query("SELECT name FROM sqlite_schema WHERE type='view' AND name GLOB '*_version_file*'").all();
  const claims = () => db.query("SELECT * FROM app_state ORDER BY key").all();
  const before = claims();
  expect(() => upgradeInstallation(db)).toThrow("interrupt");
  expect(views()).toHaveLength(3);
  expect(claims()).toEqual(before);
  db.exec("DROP TRIGGER stop_upgrade");
  upgradeInstallation(db);
  expect(views()).toEqual([]);
  expect(claims()).toEqual(before);
  expect(store.pending(workId,"op")).toEqual([registration("source")]);
  expect(store.claim(workId,"source","op","2",proof => {
    expect(proof).toEqual(authorize());
    return proof;
  })).toBe(true);
});

test("upgrade rolls back if the old worker and a producer both claim the same registration", () => {
  using db = fixture();
  historicalClaim(db);
  const ref = {clientId:"client",infoHash:"native:source"};
  installApplication(db,15);
  db.transaction(() => new RegistrationJournal(db).admit(ref,crypto.randomUUID()))();
  expect(() => upgradeInstallation(db)).toThrow("in use");
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[15]]);
  expect(new RegistrationJournal(db).state(ref).users).toHaveLength(1);
});

test("the whole pack shares one dispatch record even if activity history is unavailable", () => {
  using db = fixture();
  const store = new RetirementStore(db);
  expect(store.claim(workId,"source","op","1",authorize)).toBe(true);
  db.exec("DELETE FROM lifecycle_events; DELETE FROM app_state WHERE key='torrent-retirement:claims:v1'");
  using reopened = Database.deserialize(db.serialize());
  const restart = new RetirementStore(reopened);
  expect(restart.pending(workId,"op")).toEqual([registration("source")]);
  expect(() => assertNoRetirement(reopened,["b"])).toThrow(/retirement/);
  expect(restart.claim(workId,"source","new","2",authorize)).toBe(false);
  restart.finish(workId,"source","op","2");
  reopened.exec("DELETE FROM lifecycle_events");
  expect(restart.candidates(workId)).toEqual([]);
});

test.each(["bindingDigest","configurationDigest","consumerRevision"])(
  "item retirement keeps the registration fenced on a changed %s after restart", field => {
    using db = fixture();
    expect(new RetirementStore(db).claim(workId,"source","op","1",authorize)).toBe(true);
    using copy = Database.deserialize(db.serialize());
    expect(copy.run(`UPDATE app_state SET value_json=json_set(value_json,?,?)
      WHERE key GLOB 'torrent-retirement:admission:v1:*'`,["$.claim."+field,"f".repeat(64)]).changes).toBe(1);
    const restart = new RetirementStore(copy);
    expect(() => restart.finish(workId,"source","op","2")).toThrow(/retirement/i);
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

test("renewal cannot reactivate a retiring item omitted from the new coverage", () => {
  using db = fixture();
  const retirement = new RetirementStore(db);
  const demand = new DemandStore(db);
  expect(retirement.claim(workId,"source","op","1",authorize)).toBe(true);
  const renewal = { ...request,source:"direct",items:[item("extra")] };
  expect(() => demand.request(renewal,"2","renew")).toThrow(/retirement/);
  expect(new LifecycleStore(db).item("a").claims).toBe(0);
  retirement.finish(workId,"source","op","3");
  demand.request(renewal,"4","renew");
  for (const id of ["a","b","extra"]) expect(new LifecycleStore(db).item(id).claims).toBe(1);
});

test("pending recovers only the exact operation after restart, even when eligibility has changed", () => {
  using db = fixture(true);
  const store = new RetirementStore(db);
  expect(store.pending(workId,"op")).toEqual([]);
  expect(store.claim(workId,"source","op","1",authorize)).toBe(true);
  expect(store.claim(workId,"seed","op:2","1",authorize)).toBe(true);
  using reopened = Database.deserialize(db.serialize());
  reopened.exec("PRAGMA foreign_keys=ON");
  const restart = new RetirementStore(reopened);
  new AttemptStore(reopened).start({ id: "later",reason: "recovery",createdAt: "2",itemIds: ["b"] });
  expect(restart.candidates(workId)).toEqual([]);
  expect(restart.pending("other","op")).toEqual([]);
  expect(restart.pending(workId,"op")).toEqual([registration("source")]);
  expect(restart.pending(workId,"op:2")).toEqual([registration("seed")]);
  restart.finish(workId,"source","op","3");
  expect(restart.pending(workId,"op")).toEqual([]);
  expect(restart.pending(workId,"op:2")).toEqual([registration("seed")]);
  restart.finish(workId,"seed","op:2","4");
  expect(restart.pending(workId,"op:2")).toEqual([]);
  assertNoRetirement(reopened,["a","b"]);
});

test("cross-seeds have independent fences, including within one operation", () => {
  using db = fixture(true);
  const store = new RetirementStore(db);
  expect(store.candidates(workId)).toEqual([registration("seed"),registration("source")]);
  for (const id of ["source","seed"]) expect(store.claim(workId,id,"same","1",authorize)).toBe(true);
  expect(store.pending(workId,"same")).toEqual([registration("seed"),registration("source")]);
  store.finish(workId,"seed","same","2");
  expect(store.pending(workId,"same")).toEqual([registration("source")]);
  expect(store.candidates(workId)).toEqual([registration("source")]);
  expect(() => assertNoRetirement(db,["unrelated","b"])).toThrow(/retirement/);
  store.finish(workId,"source","same","3");
  assertNoRetirement(db,["a","b"]);
  expect(store.candidates(workId)).toEqual([]);
  expect(db.query("SELECT count(*) FROM lifecycle_transfer_files").values()).toEqual([[4]]);
});

test("recheck sibling policy demand, even if evicted, and fence all shared items", () => {
  using db = fixture(true);
  const store = new RetirementStore(db);
  const lifecycle = new LifecycleStore(db);
  expect(store.candidates(workId)).toHaveLength(2);
  lifecycle.request({ ...request,id: "later",items: [item("sibling")] });
  db.transaction(() => new VersionStore(db).share("pack","b","sibling"))();
  db.exec("INSERT INTO retention_resources VALUES('item','sibling','evicted','unknown',1,'now')");
  expect(store.claim(workId,"source","op","1",authorize)).toBe(false);
  expect(store.candidates(workId)).toEqual([]);
  lifecycle.withdraw("later",1);
  expect(store.claim(workId,"source","op","2",authorize)).toBe(false);
  db.run("UPDATE lifecycle_requests SET withdrawn_at='2000-01-01T00:00:00.000Z' WHERE id='later'");
  expect(store.claim(workId,"source","op","2",authorize)).toBe(true);
  expect(() => assertNoRetirement(db,["sibling"])).toThrow(/retirement/);
  store.finish(workId,"source","op","3");
  assertNoRetirement(db,["sibling"]);
});

test("a batch still holds the source and every sibling seed if its staged selection is lost", () => {
  using db = fixture(true);
  const store = new RetirementStore(db);
  expect(store.candidates(workId)).toHaveLength(2);
  db.transaction(() => {
    const versions = new VersionStore(db);
    versions.ensureScope("second-policy");
    versions.begin("second-policy",0,"now","pack",["b"]);
  })();
  db.exec("DELETE FROM lifecycle_publications WHERE status='staged'");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(store.candidates(workId)).toEqual([]);
  expect(store.claim(workId,"source","op","4",authorize)).toBe(false);
});

test("other open attempts and staged selections block the pack until cleared", () => {
  using db = fixture();
  const store = new RetirementStore(db);
  const attempts = new AttemptStore(db);
  attempts.start({ id: "new",reason: "upgrade",createdAt: "1",itemIds: ["b"] });
  expect(store.claim(workId,"source","op","2",authorize)).toBe(false);
  attempts.finish("new","3","cancelled");
  db.transaction(() => new VersionStore(db).stage("b","pack"))();
  expect(store.candidates(workId)).toEqual([]);
  db.exec("DELETE FROM lifecycle_publications WHERE status='staged'");
  expect(store.claim(workId,"source","op","4",authorize)).toBe(true);
});

for (const [reason,sql] of Object.entries({
  "lost viewer": "DELETE FROM lifecycle_request_items WHERE item_id='a'",
  "unproven consumers": "UPDATE lifecycle_transfers SET consumer_manifest=NULL WHERE id='source'",
  "missing reservation": "UPDATE lifecycle_acquisition_items SET reserved=0 WHERE item_id='a'",
  "unresolved identity": "INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES('pack',NULL,NULL)",
  "missing origin": "DELETE FROM lifecycle_version_transfers",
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
    const store = new RetirementStore(db);
    expect(store.candidates(workId)).toHaveLength(2);
    db.exec(sql);
    expect(store.candidates(workId)).toEqual([]);
    for (const id of ["source","seed"]) expect(store.claim(workId,id,"op","1",authorize)).toBe(false);
    assertNoRetirement(db,["a","b"]);
  });
}

test("lease checks and per-item write failures leave no partial transition", () => {
  using db = fixture();
  const stale = new RetirementStore(db,() => {
    expect(db.inTransaction).toBe(true);
    throw new Error("lost lease");
  });
  expect(() => stale.claim(workId,"source","op","1",authorize)).toThrow("lost lease");
  const store = new RetirementStore(db);
  db.exec(`CREATE TRIGGER interrupt BEFORE INSERT ON lifecycle_events
    WHEN NEW.item_id='b' BEGIN SELECT RAISE(ABORT,'interrupted'); END`);
  expect(() => store.claim(workId,"source","op","1",authorize)).toThrow("interrupted");
  assertNoRetirement(db,["a","b"]);
  db.exec("DROP TRIGGER interrupt");
  expect(store.claim(workId,"source","op","2",authorize)).toBe(true);
  expect(() => stale.finish(workId,"source","op","3")).toThrow("lost lease");
  expect(() => assertNoRetirement(db,["a"])).toThrow(/retirement/);
  store.finish(workId,"source","op","4");
  assertNoRetirement(db,["a","b"]);
});
