import { traceFixture } from "../fixtures/engine-history";
import { operationRow } from "../fixtures/operation-row";
import { expect, test } from "bun:test";
import { AttemptStore } from "@podible/lifecycle/store";
import { admitBookFormats } from "../../src/library/service";
import { openDatabase } from "../../src/db";
import { libraryRouter } from "../../src/rpc/library-router";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

test("ordinary book requests fill missing formats and explicit attempts can revisit a published edition", async () => {
  using db = openDatabase(":memory:");
  const repo = testStores(traceFixture(db));
  const viewer = repo.identity.upsertUser({provider:"local",providerUserId:"reader",username:"reader"});
  const book = repo.catalog.createBook({title:"One",author:"Test",addedByUserId:viewer.id});
  const edition = repo.assets.addManifestation({bookId:book.id,kind:"audio"});
  repo.assets.addAsset({bookId:book.id,manifestationId:edition.id,kind:"single",mime:"audio/mp4",
    totalSize:8,files:[{path:"/fixture/one.m4b",size:8,start:0,end:8,durationMs:1000}]});

  expect(admitBookFormats(repo.jobs,book.id,["audio"])).toEqual({acquisitionId:null,acquisitionIds:[]});
  const missing = admitBookFormats(repo.jobs,book.id);
  expect(missing.acquisitionIds).toHaveLength(1);
  expect(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE reserved=1").values()).toEqual([["ebook:"+book.id]]);
  expect(admitBookFormats(repo.jobs,book.id)).toEqual(missing);

  const rpc = rpcContext(repo,rpcToken(repo,viewer.id));
  for (const request of [
    () => rpc.execute(libraryRouter.routes.acquire,{bookId:book.id,media:["audio"]}),
    () => admitBookFormats(repo.jobs,book.id,["audio"],{forceAgent:true}),
    () => admitBookFormats(repo.jobs,book.id,["audio"],{priorFailure:true}),
  ]) {
    const {acquisitionId} = await request();
    expect(acquisitionId).toBeString();
    expect(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1")
      .values(acquisitionId)).toEqual([["audio:"+book.id]]);
    repo.jobs.transaction(()=>{
      expect(repo.operations.cancel("acquisition:"+acquisitionId)).toBe(true);
      new AttemptStore(db).finish(acquisitionId!,new Date().toISOString(),"cancelled");
    });
  }
});

test("lost acknowledgement replays the entire split and rejects a changed command", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(traceFixture(db));
  const book = repo.catalog.createBook({title:"One",author:"Test"});
  const command = {kind:"book",bookId:book.id,formats:["audio","ebook"],commandId:"request:1"} as const;
  const receipt = repo.jobs.admit(command);
  expect(receipt.all).toHaveLength(2);
  for (const {acquisition} of receipt.all) {
    const run = "acquisition:"+acquisition.id;
    expect(repo.operations.get(run)).toMatchObject({kind:"acquisition",status:"ready"});
    repo.jobs.transaction(()=>{
      expect(repo.operations.cancel(run)).toBe(true);
      new AttemptStore(db).finish(acquisition.id,new Date().toISOString(),"cancelled");
    });
  }
  const restarted = testStores(traceFixture(db));
  expect(restarted.jobs.admit(command)).toEqual(receipt);
  expect(() => restarted.jobs.admit({...command,formats:["audio"]})).toThrow("Admission identity conflict");
  expect(db.query("SELECT name FROM sqlite_schema WHERE name IN ('jobs','job_commands')").all()).toEqual([]);
  expect(db.query("SELECT decision->>'$.changes[0].kind' FROM engine_trace WHERE event->>'$.kind'='reserve-items'").values()).toEqual([["admit"]]);
  expect(db.query("SELECT status FROM operations").values()).toEqual([["cancelled"],["cancelled"]]);
  expect(restarted.jobs.admit({...command,commandId:"request:2"}).all.every(a=>!a.shared)).toBe(true);
});

test("a failed receipt rolls back reservations, scheduler records and request membership", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(traceFixture(db));
  db.exec(`CREATE TEMP TRIGGER reject_receipt BEFORE INSERT ON lifecycle_events
    WHEN NEW.event LIKE 'admission:%' BEGIN SELECT RAISE(ABORT,'receipt failed'); END`);
  const work = {workId:"work",items:[{id:"track",format:"track",policyKey:"default"}]};
  expect(()=>repo.itemJobs.request(42,"test",work)).toThrow("receipt failed");
  for (const table of ["lifecycle_requests","lifecycle_acquisitions","lifecycle_events","engine_trace","operations"])
    expect(db.query("SELECT count(*) FROM "+table).values()).toEqual([[0]]);
});

test("raw item and selected reuse jobs cannot replace admission, even with a plausible job key", async () => {
  using db = openDatabase(":memory:");
  const repo = testStores(traceFixture(db));
  const id = crypto.randomUUID();
  const workId = "album:1";
  for (const action of ["initial","upgrade","reuse"]) {
    const payload = { v: 1, id, action, workId };
    const idempotencyKey = "item-job:" + id;
    repo.jobs.transaction(() => {
      expect(() => repo.jobs.schedule({type:"item_lifecycle" as never,payload,idempotencyKey})).toThrow("Unknown service operation");
      expect(() => repo.jobs.schedule({type:"torrent_reuse" as never,payload,idempotencyKey})).toThrow("Unknown service operation");
    });
  }
  expect(() => repo.jobs.schedule({type:"item_lifecycle" as never})).toThrow("Unknown service operation");
  expect(db.query("SELECT name FROM sqlite_schema WHERE name IN ('jobs','job_commands')").all()).toEqual([]);
  expect(db.query("SELECT id FROM operations").all()).toEqual([]);

  const request = repo.itemJobs.request(1,"album",{workId,items:[{id:"track",format:"album-track",policyKey:"standard"}]});
  const before = Date.now();
  repo.itemJobs.change(request.requestId,1,"withdraw");
  const job = repo.jobs.latestJobByType("torrent_stewardship_collect")!;
  expect(job.type).toBe("torrent_stewardship_collect");
  const payload = JSON.parse(job.payload_json!);
  expect(payload).toEqual({operationId:expect.any(String)});
  expect(operationRow(repo.db, job.id)?.dedupe_key).toBe(`retirement:${payload.operationId}:${workId}`);
  const run = operationRow(repo.db, job.id)!.id;
  const wake = repo.operations.get(run)!;
  expect(wake).toMatchObject({kind:job.type,stage:"maintain",status:"ready"});
  expect(JSON.parse(wake.input_json)).toEqual(payload);
  expect(wake.due_ms).toBeGreaterThanOrEqual(before + 30 * 86_400_000);
  expect(wake.due_ms).toBeLessThanOrEqual(Date.now() + 30 * 86_400_000);

  // A valid UUID from a different command must not authorize this wake.
  db.run("UPDATE operations SET input_json=? WHERE receipt=?", [JSON.stringify({operationId:id}),job.id]);
  db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
  const tick = operationDispatcher({db: repo.db,getSettings:()=>repo.settings.ensureSettings()});
  await expect(tick()).rejects.toThrow("Invalid retirement wake");
});
