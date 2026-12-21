import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { terminalHistoryReader } from "../../src/db/terminal-history";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

// Preserve exactly the archived records the current worker still reads on Cyprus.
function fixture() {
  const db = new Database(":memory:");
  initializeApplication(db);
  db.exec(`CREATE TABLE terminal_history (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    generation INTEGER NOT NULL, run_id TEXT NOT NULL UNIQUE, type TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('succeeded','failed','cancelled')),
    error TEXT, attempt_count INTEGER NOT NULL, updated_at TEXT NOT NULL, failure_json TEXT
  ) STRICT;
  INSERT INTO jobs(id,type,created_at) VALUES(1,'torrent_reuse_backfill','now'),(2,'metadata_hydration','now');
  INSERT INTO job_executions(job_id,run_id) VALUES(1,'completed'),(2,'failed');
  INSERT INTO terminal_history VALUES
    (1,0,'completed','torrent_reuse_backfill','succeeded',NULL,1,'now',NULL),
    (2,0,'failed','metadata_hydration','failed','unavailable',7,'now',NULL)`);
  return db;
}

test("the dispatcher reads detached history but only executes a fresh generation on explicit retry", async () => {
  using db = fixture();
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const tick = operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings() });
  expect(await tick()).toBe(false);
  expect(repo.jobs.getJobStatus(1)).toBe("succeeded");
  expect(repo.jobs.getJob(2)).toMatchObject({ status: "failed", attempt_count: 7 });
  expect(repo.jobs.retryJob(2).status).toBe("queued");
  expect(repo.jobs.jobExecutionGeneration(2)).toBe(1);
  expect(await tick()).toBe(true);
  expect(repo.jobs.getJobStatus(2)).toBe("succeeded");
  expect(db.query("SELECT status,generation FROM terminal_history WHERE job_id=2").get())
    .toEqual({ status: "failed", generation: 0 });
  expect(repo.jobs.listExecutionJobs().every(job => repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
  const fresh = testStores(db);
  expect(fresh.jobs.getJobStatus(2)).toBe("succeeded");
  db.exec("UPDATE terminal_history SET generation=99 WHERE job_id=1");
  expect(() => testStores(db)).toThrow("Unconverted");
});

test("detached history preserves Activity failure classification and legacy retry counts", () => {
  using db = fixture();
  db.exec(`UPDATE jobs SET type='torrent_reuse' WHERE id=2;
    UPDATE terminal_history SET type='torrent_reuse',failure_json='{"stage":"metainfo","httpStatus":429}' WHERE job_id=2`);
  const reader = terminalHistoryReader(db);
  expect(reader.read(["failed"]).get("failed")).toMatchObject({ status: "failed", attempt_count: 7, error: "unavailable" });
  expect(reader.activityReuseFailure!("failed")).toEqual({ stage: "metainfo", httpStatus: 429 });
});
