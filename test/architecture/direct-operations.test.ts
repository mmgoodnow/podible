import { Database } from "bun:sqlite";
import { expect, setSystemTime, spyOn, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { settings } from "../../src/runtime/persistence/accounts";
import { openLibraryStore, operations } from "../../src/runtime/persistence/operations";
import { currentEffects } from "../../src/runtime/execution-effects";
import { LostLease } from "../../src/runtime/lease";
import { isServiceKind } from "../../src/service-operations";
import { bindServices, workerInvoker } from "../../src/worker/invoker";
import { metricsId, observeTransfers } from "../../src/worker/metrics-operation";
import { createWorkerAdmission } from "../../src/worker/operation-admission";
import { executeOperation, operationDispatcher } from "../../src/worker/operation-dispatcher";

function setup(db: Database) {
  initializeApplication(db);
  const config = settings(db).ensureSettings();
  const host = { db, getSettings: () => config, activeLocks: new Set<string>() };
  return { host, store: openLibraryStore(db), ops: operations(db) };
}

test("a scheduled service carries its own input and runs under that same operation's lease", async () => {
  using db = new Database(":memory:");
  const { host, store, ops } = setup(db);
  const input = { type: "metadata_hydration", payload: { targetVersion: 7 }, idempotencyKey: "test:metadata" } as const;
  const receipt = store.schedule(input);
  expect(store.schedule(input).id).toBe(receipt.id);
  const read = () => db.query("SELECT id, receipt, input_json FROM operations WHERE kind='metadata_hydration'").values();
  const id = read()[0]?.[0] as string;
  expect(read()).toEqual([[id, receipt.id, JSON.stringify(input.payload)]]);
  const invoke = workerInvoker.invoke;
  using calls = spyOn(workerInvoker, "invoke").mockImplementation((kind, handler, dependencies, value) => {
    expect(currentEffects()).toMatchObject({ runId: id, jobId: receipt.id, stepName: "hydrate" });
    expect(ops.get(id)).toMatchObject({ status: "running", lease: expect.any(String) });
    return invoke(kind, handler, dependencies, value);
  });
  const tick = operationDispatcher(host);
  expect(await tick()).toBe(true);
  expect(await tick()).toBe(false);
  expect(ops.get(id)).toMatchObject({ status: "done", lease: null });
  expect(store.getJobStatus(receipt.id)).toBe("succeeded");
  expect(calls).toHaveBeenCalledTimes(1);
  expect(host.activeLocks.size).toBe(0);
  for (const retired of ["item_lifecycle", "acquire", "movie_acquire", "tv_acquire", "import", "torrent_reuse", "torrent_reuse_feed"])
    expect(isServiceKind(retired)).toBe(false);
});

test("equally due services start in receipt order across dispatcher restarts", async () => {
  using db = new Database(":memory:");
  const { host, store } = setup(db);
  try {
    setSystemTime(Date.now());
    const receipts = Array.from({ length: 6 }, () => store.schedule({ type: "metadata_hydration" }).id);
    const starts: number[] = [];
    const invoke = workerInvoker.invoke;
    using calls = spyOn(workerInvoker, "invoke").mockImplementation((kind, handler, dependencies, value) => {
      starts.push(currentEffects()!.jobId!);
      return invoke(kind, handler, dependencies, value);
    });
    for (const _ of receipts) expect(await operationDispatcher(host)()).toBe(true);
    expect(starts).toEqual(receipts);
  } finally { setSystemTime(); }
});

test("a resumed service keeps its checkpoint and rejects copied, stale and repeated admissions", async () => {
  using db = new Database(":memory:");
  const { host, store, ops } = setup(db);
  const now = Date.now();
  try {
    setSystemTime(now);
    const receipt = store.schedule({ type: "metadata_hydration" });
    const take = () => {
      const ticket = createWorkerAdmission(db, [], host.activeLocks, 1000)();
      if (!ticket || !("kind" in ticket)) throw Error("Missing direct admission");
      return ticket;
    };
    const first = take();
    const run = bindServices(host, {});
    const checkpoint = { v: 1, retries: 1, decisions: {}, feeds: {}, research: {} };
    ops.checkpoint(first.claim, checkpoint);
    first.release();
    setSystemTime(now + 1001);
    const next = take();
    expect(next.receipt).toBe(receipt.id);
    expect(next.claim.id).toBe(first.claim.id);
    expect(next.claim.lease).not.toBe(first.claim.lease);
    expect(JSON.parse(next.claim.state_json!)).toEqual(checkpoint);
    await expect(executeOperation(db, first, run)).rejects.toThrow("Missing worker admission");
    await expect(executeOperation(db, { ...next }, run)).rejects.toThrow("Missing worker admission");
    expect(ops.get(next.claim.id)?.lease).toBe(next.claim.lease);
    await executeOperation(db, next, run);
    await expect(executeOperation(db, next, run)).rejects.toThrow("Missing worker admission");
    expect(ops.get(next.claim.id)?.status).toBe("done");
    expect(host.activeLocks.size).toBe(0);
  } finally { setSystemTime(); }
});

test("a cancelled service cannot commit a late result or retry under the revoked lease", async () => {
  using db = new Database(":memory:");
  const { host, store, ops } = setup(db);
  const receipt = store.schedule({ type: "metadata_hydration" });
  const invoke = workerInvoker.invoke;
  using calls = spyOn(workerInvoker, "invoke").mockImplementation((kind, handler, dependencies, input) => {
    const result = invoke(kind, handler, dependencies, input);
    ops.cancel(currentEffects()!.runId);
    return result;
  });
  const tick = operationDispatcher(host);
  await expect(tick()).rejects.toBeInstanceOf(LostLease);
  expect(await tick()).toBe(false);
  expect(calls).toHaveBeenCalledTimes(1);
  expect(store.getJobStatus(receipt.id)).toBe("cancelled");
  expect(host.activeLocks.size).toBe(0);
});

test("service retries consume the operation's own attempt limit", async () => {
  using db = new Database(":memory:");
  const { host, store, ops } = setup(db);
  const receipt = store.schedule({ type: "screen_issue_diagnosis", payload: { reportId: 0 }, maxAttempts: 2 });
  const tick = operationDispatcher(host);
  try {
    await expect(tick()).rejects.toThrow();
    const id = db.query<{ id: string }, [number]>("SELECT id FROM operations WHERE receipt=?").get(receipt.id)!.id;
    const waiting = ops.get(id)!;
    expect(waiting).toMatchObject({ status: "ready", failures: 1, lease: null });
    expect(await tick()).toBe(false);
    setSystemTime(waiting.due_ms + 1);
    await expect(tick()).rejects.toThrow();
    expect(ops.get(id)).toMatchObject({ status: "failed", failures: 2, lease: null });
    expect(store.getJobStatus(receipt.id)).toBe("failed");
    expect(host.activeLocks.size).toBe(0);
  } finally { setSystemTime(); }
});

test("an exclusive service blocks the separate sampling clock even with a different in-memory lock set", async () => {
  using db = new Database(":memory:");
  const { host, store, ops } = setup(db);
  store.schedule({ type: "reconcile", payload: { bookViewOnly: true } });
  const ticket = createWorkerAdmission(db, [], host.activeLocks)()!;
  try {
    expect(host.activeLocks.has("*")).toBe(true);
    expect(await observeTransfers({ db })).toBe(false);
    expect(ops.get(metricsId)?.status).toBe("ready");
    ops.cancel(ticket.claim.id);
  } finally { ticket.release(); }
  expect(await observeTransfers({ db })).toBe(true);
  expect(ops.get(metricsId)).toMatchObject({ status: "waiting", stage: "observe", lease: null });
  expect(await observeTransfers({ db })).toBe(false);
});
