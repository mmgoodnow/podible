import { OperationStore } from "../../src/db/operations";
import { drainBlocker } from "../../src/runtime/drain-blocker";
import { copyId, dispatch } from "../../src/media/reuse-command";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { finalizeJobJournalMigration } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { BooksRepo } from "../../src/repo";
import { advanceBackfill } from "../../src/worker/backfill-operation";
import { IndexerError, indexerFailure } from "../../src/media/indexer-errors";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { key, latestKey, targetKey } from "../../src/media/backfill-progress";
import { copyTerminalHistory, terminalHistoryReader, verifyTerminalHistory } from "../../scripts/terminal-history";
import { rehearseHandoff, stageHandoff } from "../../scripts/rehearse-handoff";

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "handoff-test-"));
  const domain = join(root, "app.sqlite"), journal = join(root, "history.sqlite");
  using db = new Database(domain);
  using history = new Database(journal);
  runMigrations(db);
  finalizeJobJournalMigration(db);
  const repo = new BooksRepo(db);
  const requestId = crypto.randomUUID();
  const job = repo.createJob({ type: "torrent_reuse_backfill", payload: { requestId } });
  const other = repo.createJob({ type: "tv_sync" });
  db.exec(`DELETE FROM operations; DROP TABLE operation_cutover;
    UPDATE job_executions SET run_id=CASE job_id WHEN 1 THEN 'sleep' ELSE 'failed' END`);
  const summary = { jobId: job.id, requestId, status: "waiting", total: 1, scanned: 0, errors: 0,
    queued: 2, skipped: 1, createdAt: "", updatedAt: "", limitPerProvider: 50 };
  const scope = { media: "audio", targetId: 5 };
  repo.setJsonState(latestKey, requestId);
  repo.setJsonState(key(requestId), summary);
  repo.setJsonState(key(requestId) + ":snapshot", { targets: [{ title: "private", query: "private", scope }], throughId: 5 });
  repo.setJsonState(targetKey(requestId, 0), { title: "private", scope, retainedDone: true,
    retainedQueued: 2, retainedSkipped: 1, providers: [{ key: "private", provider: "private",
      queued: 0, skipped: 0, status: "waiting", error: null, retryAt: 2000 }] });
  history.exec(`CREATE TABLE workflow_runs(id TEXT PRIMARY KEY, status TEXT, workflow TEXT, input TEXT, wake_at INTEGER);
    INSERT INTO workflow_runs VALUES ('sleep','sleeping','media-torrent_reuse_backfill-v1','{"jobId":1}',2000),
      ('failed','failed','media-tv_sync-v1','{"jobId":2}',NULL);
    CREATE TABLE workflow_steps(run_id TEXT, name TEXT, kind TEXT, status TEXT, output TEXT);
    INSERT INTO workflow_steps VALUES ('sleep','backfill:wait:109','sleep','sleeping',NULL)`);
  history.query("INSERT INTO workflow_steps VALUES ('sleep','backfill:round:109:finish','step','completed',?)").run(JSON.stringify(summary));
  history.exec(`ALTER TABLE workflow_runs ADD COLUMN error TEXT;
    ALTER TABLE workflow_runs ADD COLUMN updated_at INTEGER DEFAULT 1000;
    ALTER TABLE workflow_steps ADD COLUMN attempts INTEGER DEFAULT 1;
    ALTER TABLE workflow_steps ADD COLUMN error TEXT;
    CREATE TABLE workflow_events(id TEXT PRIMARY KEY,payload TEXT);
    INSERT INTO workflow_events VALUES ('podible:legacy:failed','{"legacyJob":{"attempt_count":7}}')`);
  return { domain, journal, run: () => rehearseHandoff(domain,journal),
    [Symbol.dispose]() { rmSync(root,{ recursive: true, force: true }); } };
}

test("only the sleeping backfill gets a cursor; source work and terminal failures stay untouched", async () => {
  using f = fixture();
  const report = await f.run();
  expect(report).toEqual({ inactive: 1, verified: 1, failed: 1,
    sources: { versions: 0, evidence: 0, incomplete: 0, withoutReceipts: 0 }, backfills: [{ scanned: 0, total: 1, queued: 2, skipped: 1,
    errors: 0, waiting: 1, round: 110, wake: "1970-01-01T00:00:02.000Z" }] });
  expect(await f.run()).toEqual(report);
  using db = new Database(f.domain, { readonly: true });
  expect(db.query("select * from operations").all()).toEqual([]);
});

test("a converted backfill uses its original job and can be cancelled without the journal", async () => {
  using f = fixture();
  let passes = 0;
  await rehearseHandoff(f.domain, f.journal, async (db, work, now) => {
    const repo = new BooksRepo(db);

    expect(repo.getJobStatus(1)).toBe("running");
    expect(repo.getJobStatus(2)).toBe("failed");
    expect(repo.getJobExecution(1)?.run_id).toBe(work.id);
    await advanceBackfill({ repo, getSettings: () => { throw new Error("unexpected settings read"); } }, work, {
      sources: async () => {
        passes++;
        throw new IndexerError(indexerFailure("Unavailable", 429, now + 60_000));
      }
    }, () => now);
    expect(repo.getJobStatus(1)).toBe("queued");
    expect(repo.operations.get(work.id)?.stage).toBe("providers");
    // Exercise cancellation without changing the snapshot the harness verifies.
    db.exec("SAVEPOINT stop");
    expect(repo.markJobCancelled(1).status).toBe("cancelled");
    expect(repo.operations.get(work.id)?.status).toBe("cancelled");
    db.exec("ROLLBACK TO stop; RELEASE stop");
  });
  expect(passes).toBe(1);
});

test("handoff refuses missing progress, a stale generation or another in-flight effect", async () => {
  for (const [sql, reason] of [
    ["UPDATE workflow_runs SET input='{\"jobId\":1,\"generation\":1}' WHERE id='sleep'", "generation"],
    ["UPDATE workflow_runs SET input='{\"jobId\":1}' WHERE id='failed'", "Historical execution mismatch"],
    ["DELETE FROM workflow_steps WHERE kind='step'", "completion"],
    ["UPDATE workflow_runs SET status='running' WHERE id='failed'", "Unmapped"],
    ["INSERT INTO workflow_steps VALUES ('sleep','search','step','running',NULL,1,NULL)", "Ambiguous"],
  ] as const) {
    using f = fixture();
    { using db = new Database(f.journal); db.exec(sql); }
    await expect(f.run()).rejects.toThrow(reason);
  }
  using f = fixture();
  { using db = new Database(f.domain);
    db.exec("UPDATE app_state SET value_json=json_set(value_json,'$.retainedQueued',1) WHERE key LIKE '%:target:0'"); }
  await expect(f.run()).rejects.toThrow("progress mismatch");
});

test("the dispatcher reads detached history but only executes a fresh generation on explicit retry", async () => {
  using f = fixture();
  using db = new Database(f.domain);
  db.query("ATTACH DATABASE ? AS history").run(f.journal);
  db.exec(`UPDATE history.workflow_runs SET status='completed', wake_at=NULL WHERE id='sleep';
    UPDATE jobs SET type='metadata_hydration' WHERE id=2;
    UPDATE history.workflow_runs SET workflow='media-metadata_hydration-v1' WHERE id='failed'`);
  copyTerminalHistory(db, f.journal);
  db.exec("DETACH DATABASE history; CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY); INSERT INTO operation_cutover VALUES(1)");
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  const tick = operationDispatcher({ repo, getSettings: () => repo.getSettings() });
  expect(await tick()).toBe(false);
  expect(repo.getJobStatus(1)).toBe("succeeded");
  expect(repo.getJob(2)).toMatchObject({ status: "failed", attempt_count: 7 });
  expect(repo.retryJob(2).status).toBe("queued");
  expect(repo.jobExecutionGeneration(2)).toBe(1);
  expect(await tick()).toBe(true);
  expect(repo.getJobStatus(2)).toBe("succeeded");
  expect(db.query("SELECT status,generation FROM terminal_history WHERE job_id=2").get())
    .toEqual({ status: "failed", generation: 0 });
  expect(repo.listExecutionJobs().every(job => repo.getJobExecution(job.id) !== null)).toBe(true);
  const fresh = new BooksRepo(db);
  expect(fresh.getJobStatus(2)).toBe("succeeded");
  db.exec("UPDATE terminal_history SET generation=99 WHERE job_id=1");
  expect(() => new BooksRepo(db)).toThrow("Unconverted");
});

test("detached history preserves Activity failure classification and legacy retry counts", () => {
  using f = fixture();
  using db = new Database(f.domain);
  db.exec("UPDATE jobs SET type='torrent_reuse' WHERE id=2");
  db.query("ATTACH DATABASE ? AS history").run(f.journal);
  db.exec(`UPDATE history.workflow_runs SET workflow='media-torrent_reuse-v1',
    error='{"stepName":"reuse:metainfo","message":"unavailable"}' WHERE id='failed';
    INSERT INTO history.workflow_steps VALUES ('failed','reuse:metainfo','step','failed',
      '{"code":"podible:metainfo-http:429"}',3,'unavailable')`);
  const signature = copyTerminalHistory(db,f.journal);
  db.exec("DETACH DATABASE history");
  expect(verifyTerminalHistory(db,signature)).toBe(1);
  const reader = terminalHistoryReader(db);
  expect(reader.read(["failed"]).get("failed")).toMatchObject({ status: "failed", attempt_count: 7, error: "unavailable" });
  expect(reader.activityReuseFailure!("failed")).toEqual({ stage: "metainfo", httpStatus: 429 });
  db.exec("UPDATE terminal_history SET attempt_count=0");
  expect(() => verifyTerminalHistory(db,signature)).toThrow("changed after reopen");
});

test("offline staging refuses a sleeper and preserves detached history on a drained copy", async () => {
  using f = fixture();
  const output = f.domain + ".stage";
  await expect(stageHandoff(f.domain, f.journal, output)).rejects.toThrow("Drain");
  expect(existsSync(output)).toBe(false);
  {
    using db = new Database(f.domain);
    using history = new Database(f.journal);
    history.exec("UPDATE workflow_runs SET status='completed',wake_at=NULL WHERE id='sleep'; UPDATE workflow_steps SET status='completed' WHERE kind='sleep'");
    db.exec("UPDATE app_state SET value_json=json_set(value_json,'$.status','completed') WHERE json_type(value_json,'$.scanned') IS NOT NULL");
    db.exec("INSERT INTO torrent_cache(rowid,key,url,torrent_bytes,created_at,updated_at) VALUES(711,'fixture','fixture',x'00','now','now')");
    db.exec("INSERT INTO operations(id,kind,stage,status,input_json,due_ms,updated_ms) VALUES('periodic:transfer-metrics','torrent_metrics_collect','observe','waiting','{\"v\":1}',0,0)");
  }
  {
    using db = new Database(f.domain);
    new OperationStore(db,()=>{}).enqueue("future", "unknown", "check", {});
  }
  const originals = () => [f.domain, f.journal].map(file => Bun.hash(readFileSync(file)));
  const before = originals();
  await expect(stageHandoff(f.domain, f.journal, output)).rejects.toThrow("Unconverted");
  expect(existsSync(output)).toBe(false);
  expect(originals()).toEqual(before);
  {
    using db = new Database(f.domain);
    db.exec("DELETE FROM operations WHERE id='future'");
    const input = { scope: { media: "ebook", targetId: 1 }, acquisitionId: 2 };
    new OperationStore(db,()=>{}).enqueue(copyId(JSON.stringify(input)), dispatch.kind, dispatch.stage, input);
  }
  for (const status of ["ready", "waiting"]) {
    {
      using db = new Database(f.domain);
      db.query("UPDATE operations SET status=? WHERE kind=?").run(status, dispatch.kind);
      expect(drainBlocker(db)).toBe("operations");
    }
    await expect(stageHandoff(f.domain, f.journal, output)).rejects.toThrow("Drain");
    expect(existsSync(output)).toBe(false);
  }
  {
    using db = new Database(f.domain);
    db.query("UPDATE operations SET status='done' WHERE kind=?").run(dispatch.kind);
    expect(drainBlocker(db)).toBeNull();
  }
  const result = await stageHandoff(f.domain, f.journal, output);
  expect(result).toMatchObject({ inactive: 2, verified: 2, failed: 1, backfills: [] });
  await expect(stageHandoff(f.domain, f.journal, output)).rejects.toThrow("exists");
  using original = new Database(f.domain, { readonly: true });
  expect(original.query("SELECT 1 FROM sqlite_schema WHERE name='operation_cutover'").get()).toBeNull();
  using staged = new Database(join(output, "podible.sqlite"));
  expect(staged.query("SELECT rowid AS n FROM torrent_cache").get()).toEqual({ n: 711 });
  const repo = new BooksRepo(staged);

  expect(repo.listActivityJobs().map(j => j.id)).toEqual([2]);
  expect(repo.getJobStatus(1)).toBe("succeeded");
  expect(repo.operations.get("periodic:transfer-metrics")?.status).toBe("waiting");
  expect(repo.retryJob(2).status).toBe("queued");
  expect(repo.listExecutionJobs().every(job => repo.getJobExecution(job.id) !== null)).toBe(true);
  expect(await Bun.file(join(output, "execution.sqlite")).exists()).toBe(false);
  const reopened = new BooksRepo(staged);
  expect(reopened.getJobStatus(1)).toBe("succeeded");
  expect(reopened.getJobStatus(2)).toBe("queued");
  expect(reopened.getJobExecution(2)).toEqual(repo.getJobExecution(2));
});
