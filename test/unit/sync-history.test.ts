import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import type { JobType } from "../../src/app-types";

function fixture(db: Database) {
  initializeApplication(db);
  const repo = testStores(db);
  function schedule(key: string, type: JobType = "tv_sync", payload?: object, status = "done") {
    const { id } = repo.jobs.createJob({ type, payload, idempotencyKey: key });
    const run = repo.jobs.getJobExecution(id)!.run_id;
    const claim = repo.operations.claim(type, { id: run, concurrency: 1, leaseMs: 10000 })!;
    repo.operations.advance(claim, () => status === "done" ? { to: "done" }
      : { to: "retry", reason: "fixture", limit: 1, at: Date.now() });
    return { id, run };
  }
  return { repo, schedule };
}

test("expire only old, successful, payload-free native syncs in bounded pages", () => {
  using db = new Database(":memory:");
  const { repo, schedule } = fixture(db);
  const syncs = Array.from({ length: 22 }, (_, i) => schedule("tv-native:" + i));
  const keep = [
    schedule("tv-native:50", "tv_sync", { source: "manual" }),
    schedule("manual:3"),
    schedule("tv-native:51", "tv_sync", undefined, "failed"),
    schedule("tv-native:99", "tv_feed_match"),
    schedule("tv-native:52"),
  ];
  const retry = repo.jobs.createJob({ type: "tv_sync", idempotencyKey: "tv-native:55" });
  repo.jobs.markJobCancelled(retry.id);
  repo.jobs.retryJob(retry.id);
  const claim = repo.operations.claim("tv_sync", {
    id: repo.jobs.getJobExecution(retry.id)!.run_id, concurrency: 1, leaseMs: 10000,
  })!;
  repo.operations.advance(claim, () => ({ to: "done" }));
  expect(repo.jobs.jobExecutionGeneration(retry.id)).toBe(1);
  const cutoff = Date.now() + 100;
  db.query("UPDATE operations SET updated_ms=? WHERE id=?").run(cutoff, keep.at(-1)!.run);
  const active = repo.jobs.createJob({ type: "tv_sync", idempotencyKey: "tv-native:53" });
  expect(repo.operations.pruneSyncHistory(cutoff)).toBe(20);
  expect(repo.operations.pruneSyncHistory(cutoff)).toBe(2);
  expect(repo.operations.pruneSyncHistory(cutoff)).toBe(0);
  for (const { id, run } of syncs) {
    expect(repo.jobs.getJob(id)).toBeNull();
    expect(repo.jobs.getJobExecution(id)).toBeNull();
    expect(repo.operations.get(run)).toBeNull();
  }
  const fresh = testStores(db);
  expect(fresh.jobs.getJobStatus(retry.id)).toBe("succeeded");
  expect(fresh.jobs.getJobStatus(active.id)).toBe("queued");
  expect(keep.map(job => fresh.jobs.getJobStatus(job.id))).toEqual(["succeeded","succeeded","failed","succeeded","succeeded"]);
});

test("a domain reference blocks the entire sync cleanup transaction", () => {
  using db = new Database(":memory:");
  const { repo, schedule } = fixture(db);
  const a = schedule("movie-seerr:1", "movie_dual_write_sync");
  const b = schedule("tv-seerr:2", "tv_sync");
  db.exec("CREATE TABLE retained(job_id INTEGER REFERENCES jobs(id))");
  db.query("INSERT INTO retained VALUES (?)").run(b.id);
  expect(() => repo.operations.pruneSyncHistory(Date.now() + 100)).toThrow("FOREIGN KEY");
  expect(repo.jobs.getJobStatus(a.id)).toBe("succeeded");
  expect(repo.jobs.getJobStatus(b.id)).toBe("succeeded");
  expect(db.query("PRAGMA foreign_key_check").get()).toBeNull();
});

test("startup retires only unfinished comparisons, preserving history and request sync", () => {
  using db = new Database(":memory:");
  const { repo } = fixture(db);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name LIKE '%_shadow_%'").all()).toEqual([]);
  const current = repo.jobs.createJob({ type: "tv_sync" });
  const cases = [
    ["movie_shadow_sync", "ready"], ["movie_shadow_evaluate", "running"],
    ["tv_shadow_sync", "waiting"], ["tv_shadow_evaluate", "failed"], ["tv_shadow_sync", "done"],
  ] as const;
  const ids = cases.map(([kind, status]) => {
    const jobId = Number(db.run("INSERT INTO jobs(type,created_at) VALUES(?,?)", [kind, new Date().toISOString()]).lastInsertRowid);
    const run = "job:" + kind + ":" + jobId + ":0";
    db.run("INSERT INTO operations(id,kind,stage,input_json,status,lease,due_ms,updated_ms) VALUES(?,?,?,?,?,?,?,?)",
      [run, kind, kind.endsWith("sync") ? "sync" : "evaluate", JSON.stringify({ v: 1, jobId, generation: 0 }),
        status, status === "running" ? "old-lease" : null, Date.now() + 60000, Date.now()]);
    db.run("INSERT INTO job_executions(job_id,run_id) VALUES(?,?)", [jobId, run]);
    return jobId;
  });
  for (let restart = 0; restart < 2; restart++) {
    const { jobs } = testStores(db);
    expect(ids.map(id => jobs.getJob(id)?.status)).toEqual(["cancelled", "cancelled", "cancelled", "failed", "succeeded"]);
    expect(jobs.getJobStatus(current.id)).toBe("queued");
    expect(jobs.listActivityJobs().map(job => job.id)).toEqual([current.id]);
    expect(() => jobs.retryJob(ids[3]!)).toThrow("Historical job");
    expect(db.query("SELECT id FROM operations WHERE lease IS NOT NULL").all()).toEqual([]);
  }
});
