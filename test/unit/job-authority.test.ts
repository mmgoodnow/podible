import { claimOperation, operationRow } from "../fixtures/operation-row";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";

test("a failed retry is atomic and a successful retry keeps one execution record", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const { id } = repo.jobs.schedule({ type: "tv_sync" });
  repo.jobs.cancel(id);
  const original = operationRow(repo.db, id)!;
  db.exec("CREATE TEMP TRIGGER interfere AFTER UPDATE OF generation ON operations BEGIN SELECT RAISE(ABORT,'interrupted'); END");
  expect(() => repo.jobs.retry(id)).toThrow("interrupted");
  expect(operationRow(repo.db, id)).toEqual(original);
  expect(operationRow(repo.db, id)?.generation).toBe(0);
  expect(repo.jobs.getJobStatus(id)).toBe("cancelled");
  db.exec("DROP TRIGGER interfere");
  expect(repo.jobs.retry(id).status).toBe("queued");
  expect(operationRow(repo.db, id)).toEqual({ ...original, generation: 1 });
  expect(db.query("SELECT receipt,generation,status FROM operations").values()).toEqual([[id,1,"ready"]]);
});

test("sync cleanup restores the receipt if operation deletion fails", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const { id } = repo.jobs.schedule({ type: "tv_sync", idempotencyKey: "tv-native:1" });
  const run = operationRow(repo.db, id)!.id;
  const claim = claimOperation(repo.operations, "tv_sync", { id: run, concurrency: 1, leaseMs: 10000 })!;
  repo.operations.advance(claim, () => ({ to: "done" }));
  db.exec("CREATE TEMP TRIGGER retain BEFORE DELETE ON operations BEGIN SELECT RAISE(IGNORE); END");
  expect(() => repo.operations.pruneSyncHistory(Date.now() + 100)).toThrow("Sync history changed");
  expect(operationRow(repo.db, id)?.id).toBe(run);
  expect(repo.jobs.getJobStatus(id)).toBe("succeeded");
});
