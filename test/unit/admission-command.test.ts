import { expect, test } from "bun:test";
import { AttemptStore } from "@podible/lifecycle/store";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

test("lost acknowledgement replays the entire split and rejects a changed command", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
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
  const restarted = testStores(db);
  expect(restarted.jobs.admit(command)).toEqual(receipt);
  expect(() => restarted.jobs.admit({...command,formats:["audio"]})).toThrow("Admission identity conflict");
  expect(db.query("SELECT * FROM jobs").all()).toEqual([]);
  expect(db.query("SELECT decision->>'$.changes[0].kind' FROM lifecycle_engine_events WHERE event->>'$.kind'='reserve-items'").values()).toEqual([["admit"]]);
  expect(db.query("SELECT status FROM operations").values()).toEqual([["cancelled"],["cancelled"]]);
  expect(restarted.jobs.admit({...command,commandId:"request:2"}).all.every(a=>!a.shared)).toBe(true);
});

test("a failed receipt rolls back reservations, scheduler records and request membership", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  db.exec(`CREATE TEMP TRIGGER reject_receipt BEFORE INSERT ON lifecycle_events
    WHEN NEW.event LIKE 'admission:%' BEGIN SELECT RAISE(ABORT,'receipt failed'); END`);
  const work = {workId:"work",items:[{id:"track",format:"track",policyKey:"default"}]};
  expect(()=>repo.itemJobs.request(42,"test",work)).toThrow("receipt failed");
  for (const table of ["lifecycle_requests","lifecycle_acquisitions","lifecycle_events","lifecycle_engine_events","jobs","job_executions","operations"])
    expect(db.query("SELECT count(*) FROM "+table).values()).toEqual([[0]]);
});

test("raw item and selected reuse jobs cannot replace admission, even with a plausible job key", async () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const id = crypto.randomUUID();
  const workId = "album:1";
  for (const action of ["initial","upgrade","reuse"]) {
    const payload = { v: 1, id, action, workId };
    const idempotencyKey = "item-job:" + id;
    repo.jobs.transaction(() => {
      expect(() => repo.jobs.createJob({type:"item_lifecycle",payload,idempotencyKey})).toThrow("require admission");
      expect(() => repo.jobs.createJob({type:"torrent_reuse",payload,idempotencyKey})).toThrow("require admission");
    });
  }
  expect(() => repo.jobs.createJob({type:"item_lifecycle"})).toThrow("require admission");
  expect(db.query("SELECT * FROM jobs").all()).toEqual([]);
  expect(db.query("SELECT * FROM job_executions").all()).toEqual([]);

  const request = repo.itemJobs.request(1,"album",{workId,items:[{id:"track",format:"album-track",policyKey:"standard"}]});
  const before = Date.now();
  repo.itemJobs.change(request.requestId,1,"withdraw");
  const job = repo.jobs.latestJobByType("torrent_stewardship_collect")!;
  expect(job.type).toBe("torrent_stewardship_collect");
  const payload = JSON.parse(job.payload_json!);
  expect(payload).toEqual({operationId:expect.any(String)});
  expect(repo.jobs.jobDedupeKey(job.id)).toBe(`retirement:${payload.operationId}:${workId}`);
  const run = repo.jobs.getJobExecution(job.id)!.run_id;
  const wake = repo.operations.get(run)!;
  expect(wake).toMatchObject({kind:job.type,stage:"maintain",status:"ready"});
  expect(JSON.parse(wake.input_json)).toMatchObject({jobId:job.id});
  expect(wake.due_ms).toBeGreaterThanOrEqual(before + 30 * 86_400_000);
  expect(wake.due_ms).toBeLessThanOrEqual(Date.now() + 30 * 86_400_000);

  // A valid UUID from a different command must not authorize this wake.
  db.run("UPDATE jobs SET payload_json=? WHERE id=?", [JSON.stringify({operationId:id}),job.id]);
  db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
  const tick = operationDispatcher({db: repo.db,getSettings:()=>repo.settings.ensureSettings()});
  await expect(tick()).rejects.toThrow("Invalid retirement wake");
});
