import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration, runMigrations } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import type { JobType } from "../../src/app-types";

function fixture(db: Database) {
  runMigrations(db);
  finalizeJobJournalMigration(db);
  const repo = new BooksRepo(db);
  repo.useOperationJobs();
  function schedule(key: string, type: JobType = "tv_sync", payload?: object, status = "done") {
    const { id } = repo.createJob({ type, payload, idempotencyKey: key });
    const run = repo.getJobExecution(id)!.run_id;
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
    schedule("tv-shadow:99", "tv_shadow_evaluate"),
    schedule("tv-native:52"),
  ];
  const retry = repo.createJob({ type: "tv_sync", idempotencyKey: "tv-native:55" });
  repo.markJobCancelled(retry.id);
  repo.retryJob(retry.id);
  const claim = repo.operations.claim("tv_sync", {
    id: repo.getJobExecution(retry.id)!.run_id, concurrency: 1, leaseMs: 10000,
  })!;
  repo.operations.advance(claim, () => ({ to: "done" }));
  expect(repo.jobExecutionGeneration(retry.id)).toBe(1);
  const cutoff = Date.now() + 100;
  db.query("UPDATE operations SET updated_ms=? WHERE id=?").run(cutoff, keep.at(-1)!.run);
  const active = repo.createJob({ type: "tv_sync", idempotencyKey: "tv-native:53" });
  expect(repo.operations.pruneSyncHistory(cutoff)).toBe(20);
  expect(repo.operations.pruneSyncHistory(cutoff)).toBe(2);
  expect(repo.operations.pruneSyncHistory(cutoff)).toBe(0);
  for (const { id, run } of syncs) {
    expect(repo.getJob(id)).toBeNull();
    expect(repo.getJobExecution(id)).toBeNull();
    expect(repo.operations.get(run)).toBeNull();
  }
  const fresh = new BooksRepo(db);
  fresh.useOperationJobs();
  expect(fresh.getJobStatus(retry.id)).toBe("succeeded");
  expect(fresh.getJobStatus(active.id)).toBe("queued");
  expect(keep.map(job => fresh.getJobStatus(job.id))).toEqual(["succeeded","succeeded","failed","succeeded","succeeded"]);
});

test("a domain reference blocks the entire sync cleanup transaction", () => {
  using db = new Database(":memory:");
  const { repo, schedule } = fixture(db);
  const a = schedule("movie-shadow-sync:1", "movie_shadow_sync");
  const b = schedule("tv-shadow:2", "tv_shadow_sync");
  db.exec("CREATE TABLE retained(job_id INTEGER REFERENCES jobs(id))");
  db.query("INSERT INTO retained VALUES (?)").run(b.id);
  expect(() => repo.operations.pruneSyncHistory(Date.now() + 100)).toThrow("FOREIGN KEY");
  expect(repo.getJobStatus(a.id)).toBe("succeeded");
  expect(repo.getJobStatus(b.id)).toBe("succeeded");
  expect(db.query("PRAGMA foreign_key_check").get()).toBeNull();
});
