import { expect, test } from "bun:test";
import { previous } from "../fixtures/operation-upgrade";
import { initializeApplication } from "../../src/db";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { metricsId, observeTransfers } from "../../src/worker/metrics-operation";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

// Preserve exactly the archived records the current worker still reads on Cyprus.
function fixture() {
  const db = previous();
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
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const tick = operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings() });
  expect(await tick()).toBe(false);
  expect(repo.jobs.getJobStatus(1)).toBe("succeeded");
  expect(repo.jobs.getJob(2)).toMatchObject({ status: "failed", attempt_count: 7 });
  expect(repo.jobs.retry(2).status).toBe("queued");
  expect(repo.jobs.jobExecutionGeneration(2)).toBe(1);
  expect(await tick()).toBe(true);
  expect(repo.jobs.getJobStatus(2)).toBe("succeeded");
  expect(db.query("SELECT status,generation FROM terminal_history WHERE job_id=2").get())
    .toEqual({ status: "failed", generation: 0 });
  expect(repo.jobs.listExecutionJobs().every(job => repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
  const fresh = testStores(db);
  expect(fresh.jobs.getJobStatus(2)).toBe("succeeded");
  db.exec("UPDATE terminal_history SET generation=99 WHERE job_id=1");
  // After conversion the archive is immutable input to a completed migration.
  expect(testStores(db).jobs.getJobStatus(1)).toBe("succeeded");
});

test("a detached history generation mismatch blocks the operation upgrade", () => {
  using db = fixture();
  db.exec("UPDATE terminal_history SET generation=99 WHERE job_id=1");
  expect(() => initializeApplication(db)).toThrow("Unconverted");
});

test("detached history preserves Activity failure classification and legacy retry counts", () => {
  using db = fixture();
  db.exec(`UPDATE jobs SET type='torrent_reuse' WHERE id=2;
    UPDATE terminal_history SET type='torrent_reuse',failure_json='{"stage":"metainfo","httpStatus":429}' WHERE job_id=2`);
  initializeApplication(db);
  const reader = testStores(db).jobs;
  expect(reader.getJob(2)).toMatchObject({ status: "failed", attempt_count: 7, error: "unavailable" });
  expect(reader.listActivityJobs()).toMatchObject([{id:2,type:"torrent_reuse",status:"failed"}]);
  expect(() => reader.retry(2)).toThrow("Historical");
  expect(reader.activityReuseFailure(2)).toEqual({ stage: "metainfo", httpStatus: 429 });
});

test("archived transfer jobs remain readable via RPC without becoming executable alongside the clock", async () => {
  using db = fixture();
  db.exec(`UPDATE jobs SET type='torrent_metrics_collect';
    UPDATE terminal_history SET type='torrent_metrics_collect';
    INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms)
    VALUES('periodic:transfer-metrics','torrent_metrics_collect','observe','{"v":1}','waiting',0,0)`);
  const history = db.query("SELECT * FROM terminal_history ORDER BY job_id");
  const before = history.all();
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "archive", username: "archive", isAdmin: true });
  repo.identity.createSession(user.id, hashSessionToken("archive"), null, "browser");
  const handler = createPodibleFetchHandler(db, Date.now());
  async function rpc(method: string, params: object) {
    const response = await handler(new Request("http://localhost/rpc", {
      method: "POST", headers: { "Content-Type": "application/json", cookie: "podible_session=archive" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    }));
    expect(response.status).toBe(200);
    return response.json();
  }
  const type = "torrent_metrics_collect";
  const success = { id: 1, type, status: "succeeded", attempt_count: 1 };
  const failed = { id: 2, type, status: "failed", attempt_count: 7, error: "unavailable" };
  expect(await rpc("jobs.get", { jobId: 1 })).toMatchObject({ result: { job: success } });
  for (const filter of [{ type }, {}])
    expect(await rpc("jobs.list", filter)).toMatchObject({ result: { jobs: [failed, success] } });
  // @ts-expect-error An old result is not an executable input, even from an untyped caller.
  expect(() => repo.jobs.schedule({ type })).toThrow("Unknown service operation");
  expect(() => repo.jobs.retry(2)).toThrow("Historical job cannot be retried");
  expect(await operationDispatcher({ db, getSettings: () => repo.settings.ensureSettings() })()).toBe(false);
  expect(await observeTransfers({ db, transferMetricsAdapters: { connection: null } })).toBe(true);
  expect(db.query("SELECT id,status FROM operations WHERE created_at IS NULL").all()).toEqual([{ id: metricsId, status: "waiting" }]);
  expect(history.all()).toEqual(before);
  expect(testStores(db).jobs.listJobsByType(type)).toMatchObject([failed, success]);
});

test.each(["ready", "waiting", "running", "failed"])("a leftover %s metrics job blocks startup instead of being abandoned", status => {
  using db = fixture();
  const run = "job:torrent_metrics_collect:3:0";
  db.run("INSERT INTO jobs(id,type,created_at) VALUES(3,'torrent_metrics_collect','now')");
  db.run("INSERT INTO job_executions(job_id,run_id) VALUES(3,?)", [run]);
  db.run(`INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms,lease)
    VALUES(?,'torrent_metrics_collect','sample','{"v":1,"jobId":3,"generation":0}',?,0,0,?)`,
    [run, status, status === "running" ? "expired" : null]);
  expect(() => initializeApplication(db)).toThrow();
  expect(db.query("SELECT status FROM operations WHERE id=?").get(run)).toEqual({ status });
});
