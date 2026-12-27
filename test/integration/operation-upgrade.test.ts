import { expect, test } from "bun:test";
import type { Database } from "bun:sqlite";
import { previous } from "../fixtures/operation-upgrade";
import { initializeApplication, openDatabase } from "../../src/db";
import { openLibraryStore } from "../../src/runtime/persistence/operations";
import { retentionClaims } from "../../src/db/lifecycle/retention-claims";
import { publisherExecution } from "../../src/db/lifecycle/publications";
import { BookRemovalInventory } from "../../src/db/lifecycle/evictions";

function queued(db: Database, id: number, kind = "tv_sync", status = "ready", stage = "sync") {
  const run = "job:"+kind+":"+id+":0";
  db.run("INSERT INTO jobs(id,type,created_at) VALUES (?,?,'2026-09-05T10:30:00.000Z')",[id,kind]);
  db.run("INSERT INTO job_executions(job_id,run_id) VALUES (?,?)",[id,run]);
  db.run(`INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms,lease)
    VALUES (?,?,?,?,?,123456,1000,?)`,[run,kind,stage,JSON.stringify({v:1,jobId:id,generation:0}),status,status==="running" ? "hold" : null]);
}

test("operation upgrade keeps receipts, retry checkpoints and scheduled work across restart", () => {
  using db = previous();
  queued(db,1,"chapter_analysis","failed","transcribe");
  queued(db,2,"indexer_feed_sync","running","ingest");
  db.exec(`UPDATE jobs SET payload_json='{"manifestationId":12}',max_attempts=9,dedupe_key='analysis:12' WHERE id=1;
    UPDATE operations SET failures=2,failure='timeout',state_json='{"page":5}',wake_seq=3 WHERE kind='chapter_analysis';
    UPDATE sqlite_sequence SET seq=80 WHERE name='jobs';
    INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms)
    VALUES ('acquisition:abc','acquisition','run','{"acquisitionId":"abc"}','waiting',90000,2000)`);
  initializeApplication(db);
  const store = openLibraryStore(db);
  expect(store.acquisitionReceipt("abc")).toBeGreaterThan(80);
  expect(store.getJob(1)).toMatchObject({status:"failed",attempt_count:2,max_attempts:9,error:"timeout",
    payload_json:'{"manifestationId":12}'});
  expect(db.query("SELECT status,due_ms,lease FROM operations WHERE receipt=2").get())
    .toEqual({status:"running",due_ms:123456,lease:"hold"});
  const first = store.getJobExecution(1);
  expect(store.retry(1).status).toBe("queued");
  expect(db.query("SELECT stage,state_json,wake_seq FROM operations WHERE receipt=1").get())
    .toEqual({stage:"transcribe",state_json:'{"page":5}',wake_seq:3});
  initializeApplication(db);
  const next = openLibraryStore(db);
  expect(next.getJobExecution(1)).toEqual(first);
  expect(next.schedule({type:"chapter_analysis",idempotencyKey:"analysis:12"}).id).toBe(1);
  expect(next.schedule({type:"tv_sync"}).id).toBeGreaterThan(next.acquisitionReceipt("abc"));
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name IN ('jobs','job_executions','job_commands')").all()).toEqual([]);
  expect(db.query("SELECT count(*) AS n FROM pragma_foreign_key_list('lifecycle_contributions') WHERE [table]='operations' AND [to]='receipt'").get()).toEqual({n:2});
});

test("startup retires only unfinished comparisons, preserving history and request sync", () => {
  using db = previous();
  queued(db,1,"movie_shadow_sync");
  queued(db,2,"movie_shadow_evaluate","running");
  queued(db,3,"tv_shadow_sync","waiting");
  queued(db,4,"tv_shadow_evaluate","failed");
  queued(db,5,"tv_shadow_sync","done");
  queued(db,6);
  initializeApplication(db);
  const store = openLibraryStore(db);
  expect([1,2,3,4,5,6].map(id=>store.getJobStatus(id))).toEqual([
    "cancelled","cancelled","cancelled","failed","succeeded","queued",
  ]);
  expect(() => store.retry(4)).toThrow("Historical");
  expect(store.pendingJobs().map(job=>job.id)).toEqual([6]);
});

for (const [name,invalid] of Object.entries({
  "owner token":"UPDATE job_executions SET owner_token='another-worker'",
  "pending command":"INSERT INTO job_commands VALUES(1,1,'cancel')",
  "orphan link":"DELETE FROM job_executions",
  "missing execution":"DELETE FROM operations",
  "wrong run":"UPDATE job_executions SET run_id='elsewhere'",
  "wrong generation":"UPDATE jobs SET execution_generation=1",
  "mismatched input":`UPDATE operations SET input_json='{"v":1,"jobId":2,"generation":0}'`,
  "extra input field":`UPDATE operations SET input_json='{"v":1,"jobId":1,"generation":0,"extra":0}'`,
  "boolean input":`UPDATE operations SET input_json='{"v":true,"jobId":1,"generation":0}'`,
  "bad stage":"UPDATE operations SET stage='unrecognized'",
  "retired import":`UPDATE jobs SET type='import'; UPDATE job_executions SET run_id='job:import:1:0';
    UPDATE operations SET id='job:import:1:0',kind='import',stage='inspect'`,
  "unsafe payload":"UPDATE jobs SET payload_json='invalid'",
})) test("operation upgrade rolls back on "+name, () => {
  using db = previous();
  queued(db,1);
  db.exec(invalid);
  expect(() => initializeApplication(db)).toThrow();
  expect(db.query("SELECT revision FROM lifecycle_installation").get()).toEqual({revision:61});
  expect(db.query("SELECT id FROM jobs").get()).toEqual({id:1});
  expect(db.query("PRAGMA foreign_keys").get()).toEqual({foreign_keys:1});
});

test("retention and publication ownership stay conservative across service and direct operation states", () => {
  using db = openDatabase(":memory:");
  const repo = openLibraryStore(db);
  const inventory = new BookRemovalInventory(db);
  const sync = repo.schedule({type:"reconcile"});
  const claims = () => retentionClaims(db,{movie:9});
  expect(claims().libraryWriter).toBe(true);
  expect(inventory.bookBusy(9)).toBe(false);
  expect(repo.cancel(sync.id).status).toBe("cancelled");
  expect(claims().libraryWriter).toBe(false);
  expect(repo.retry(sync.id).status).toBe("queued");
  expect(claims().libraryWriter).toBe(true);
  expect(publisherExecution(db,"movie",9)).toBeNull();
  db.exec(`INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms)
    VALUES('acquisition:movie:9','acquisition','run','{"acquisitionId":"movie:9"}','waiting',100,1)`);
  expect(publisherExecution(db,"movie",9)).toBe(1);
  db.exec("UPDATE operations SET status='done' WHERE kind='acquisition'");
  expect(publisherExecution(db,"movie",9)).toBe(0);
  db.exec(`UPDATE operations SET input_json='{"acquisitionId":"movie:99"}' WHERE kind='acquisition'`);
  expect(publisherExecution(db,"movie",9)).toBeNull();
});

test("retention sees a live acquisition past a historical receipt and the attempt's finish time", () => {
  using db = previous();
  db.exec(`INSERT INTO movies VALUES(1,123,'{}','now');
    INSERT INTO lifecycle_publication_scopes(id) VALUES ('movie:9');
    INSERT INTO movie_target_keys(id,movie_id,policy_key,policy_json,created_at) VALUES(9,1,'standard','{}','now');
    INSERT INTO movie_attempt_keys(id,target_id) VALUES(4,9);
    INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('movie:4','initial','open','now');
    INSERT INTO jobs(id,type,created_at,acquisition_id,payload_json)
      VALUES(1,'movie_acquire','now','movie:4','{"acquisitionId":4}');
    INSERT INTO job_executions(job_id,run_id) VALUES(1,'archive:4');
    CREATE TABLE terminal_history(job_id INTEGER PRIMARY KEY REFERENCES jobs(id),generation INTEGER,
      type TEXT,run_id TEXT,status TEXT,attempt_count INTEGER,updated_at TEXT,error TEXT,failure_json TEXT);
    INSERT INTO terminal_history VALUES(1,0,'movie_acquire','archive:4','succeeded',1,'now',NULL,NULL);
    INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms,lease)
      VALUES('acquisition:movie:4','acquisition','run','{"acquisitionId":"movie:4"}','running',1000,100,'lease');`);
  initializeApplication(db);
  const conflicts = () => retentionClaims(db,{movie:9}).activeAcquisitions;
  expect(conflicts()).toBe(1);
  db.exec("UPDATE lifecycle_acquisitions SET status='finished',finished_at='later' WHERE id='movie:4'");
  expect(conflicts()).toBe(1);
  db.exec("UPDATE operations SET status='done',lease=NULL WHERE id='acquisition:movie:4'");
  expect(conflicts()).toBe(0);
  db.exec(`INSERT INTO movie_attempt_keys(id,target_id) VALUES(5,9);
    INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('movie:5','initial','open','now');`);
  expect(conflicts()).toBe(1);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
