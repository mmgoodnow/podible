import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { operationId } from "../../src/db/operation-jobs";
import { testStores } from "../fixtures/stores";

for (const [field, mutation] of [
  ["owner", "UPDATE job_executions SET owner_token='other'"],
  ["link", "UPDATE job_executions SET run_id='other'"],
  ["generation", "UPDATE jobs SET execution_generation=9"],
]) {
  test(`retry rolls back the new operation if the ${field} changes during enqueue`, () => {
    using db = new Database(":memory:");
    initializeApplication(db);
    const repo = testStores(db);
    const { id } = repo.jobs.createJob({ type: "tv_sync" });
    repo.jobs.markJobCancelled(id);
    const original = repo.jobs.getJobExecution(id);
    const replacement = operationId("tv_sync", id, 1);
    db.exec(`CREATE TEMP TRIGGER interfere AFTER INSERT ON operations BEGIN ${mutation}; END`);
    expect(() => repo.jobs.retryJob(id)).toThrow("Job execution changed");
    expect(repo.operations.get(replacement)).toBeFalsy();
    expect(repo.jobs.getJobExecution(id)).toEqual(original);
    expect(repo.jobs.jobExecutionGeneration(id)).toBe(0);
    expect(repo.jobs.getJobStatus(id)).toBe("cancelled");

    db.exec("DROP TRIGGER interfere");
    expect(repo.jobs.retryJob(id).status).toBe("queued");
    expect(repo.jobs.getJobExecution(id)?.run_id).toBe(replacement);
    expect(repo.jobs.jobExecutionGeneration(id)).toBe(1);
  });
}

test("sync cleanup restores the job and execution link if operation deletion fails", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const { id } = repo.jobs.createJob({ type: "tv_sync", idempotencyKey: "tv-native:1" });
  const run = repo.jobs.getJobExecution(id)!.run_id;
  const claim = repo.operations.claim("tv_sync", { id: run, concurrency: 1, leaseMs: 10000 })!;
  repo.operations.advance(claim, () => ({ to: "done" }));
  db.exec("CREATE TEMP TRIGGER retain BEFORE DELETE ON operations BEGIN SELECT RAISE(IGNORE); END");
  expect(() => repo.operations.pruneSyncHistory(Date.now() + 100)).toThrow("Sync history changed");
  expect(repo.jobs.getJobExecution(id)?.run_id).toBe(run);
  expect(repo.jobs.getJobStatus(id)).toBe("succeeded");
});
