import { claimOperation } from "../fixtures/operation-row";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { metricsWork } from "../../src/db/service-operations";
import { metricsId } from "../../src/db/operations";
import { testStores } from "../fixtures/stores";
import { drainBlocker } from "../../src/runtime/drain-blocker";
import { LostLease } from "../../src/runtime/lease";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { tickJob } from "../fixtures/native-worker";

test("only an expired disposable observation stops blocking handoff and exclusive admission", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const ops = repo.operations;
  ops.enqueue(metricsId, metricsWork.kind, "observe", { v: 1 });
  expect(claimOperation(ops, metricsWork.kind, { ...metricsWork, id: metricsId })).not.toBeNull();
  expect(drainBlocker(db)).toBe("operations");
  const job = repo.jobs.schedule({ type: "tv_reconcile" });
  const host = { db: repo.db, getSettings: () => repo.settings.ensureSettings() };
  expect(await operationDispatcher(host)()).toBe(false);
  expect(repo.jobs.getJob(job.id)?.status).toBe("queued");
  db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(metricsId);
  expect(drainBlocker(db)).toBe("operations");
  // Admission is synchronous; revoke this real exclusive turn before its acknowledgement.
  const pending = tickJob(host, job.id);
  expect(repo.jobs.getJob(job.id)?.status).toBe("running");
  db.exec("UPDATE operations SET due_ms=0 WHERE status='running'");
  expect(drainBlocker(db)).toBe("operations");
  repo.jobs.cancel(job.id);
  await expect(pending).rejects.toThrow(LostLease);
  expect(repo.jobs.getJob(job.id)?.status).toBe("cancelled");
  expect(drainBlocker(db)).toBeNull();
  expect(ops.get(metricsId)?.status).toBe("running");
  db.query("UPDATE operations SET stage='unknown' WHERE id=?").run(metricsId);
  expect(drainBlocker(db)).toBe("operations");
});
