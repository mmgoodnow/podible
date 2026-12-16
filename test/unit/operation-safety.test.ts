import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import {
  currentEffects, effectCheckpoint, effectPhase, executionDiagnostics, StepDeadlineError,
} from "../../src/runtime/execution-effects";
import { claimJob } from "../../src/worker/operation-admission";
import { runJobOperation } from "../../src/worker/job-operation";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createOperationRuntime } from "../../src/worker/operation-runtime";

function setup(db: Database) {
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  return { repo, getSettings: () => repo.getSettings(), activeLocks: new Set<string>() };
}

test.each(["resolve", "reject"])("idle abort fences late %s and renews until the writer exits", async settlement => {
  using db = new Database(":memory:");
  const ctx = setup(db);
  const { repo, activeLocks } = ctx;
  const job = repo.createJob({ type: "tv_reconcile", maxAttempts: 2 });
  const id = repo.getJobExecution(job.id)!.run_id;
  const release = Promise.withResolvers<void>();
  let settled = false;
  let refused: unknown;
  const tick = operationDispatcher(ctx, {
    leaseMs: 240, stallMs: 35,
    async processJob(worker) {
      await release.promise;
      try { worker.repo.setJsonState("too-late", true); } catch (error) { refused = error; }
      if (settlement === "reject") throw new Error("HTTP 401 private provider response");
      return "done";
    },
  });
  const pending = tick().catch(error => error).finally(() => { settled = true; });
  const initial = repo.operations.get(id)!;
  try {
    await Bun.sleep(340);
    expect(settled).toBe(false);
    expect(executionDiagnostics().find(effect => effect.runId === id)).toMatchObject({ aborted: true, stalled: true });
    expect(activeLocks.has("*")).toBe(true);
    expect(await tick()).toBe(false);
    const current = repo.operations.get(id)!;
    expect(current).toMatchObject({ status: "running", lease: initial.lease, failures: 0 });
    expect(current.due_ms).toBeGreaterThan(initial.due_ms);
    // Independent admission cannot rely on this dispatcher's in-memory locks.
    expect(claimJob(new BooksRepo(db), job.type)).toBeNull();
  } finally {
    release.resolve();
    await pending;
  }
  expect(await pending).toBeInstanceOf(StepDeadlineError);
  expect(refused).toBeInstanceOf(StepDeadlineError);
  expect(repo.getJsonState("too-late")).toBeNull();
  expect(activeLocks.size).toBe(0);
  expect(executionDiagnostics()).toEqual([]);
  expect(repo.operations.get(id)).toMatchObject({ status: "ready", failures: 1, failure: "operation-stalled", lease: null });
  expect(await tick()).toBe(false);
});

test("phases, checkpoints and durable receipts extend the inactivity budget across multiple deadlines", async () => {
  using db = new Database(":memory:");
  const ctx = setup(db);
  const job = ctx.repo.createJob({ type: "metadata_hydration" });
  const tick = operationDispatcher(ctx, { stallMs: 120, async processJob(worker) {
    for (const progress of [effectCheckpoint, () => effectPhase("next"), worker.assertOperationActive!,
      () => worker.syncReceipts!.recordFeed("fixture", "committed")]) {
      await Bun.sleep(70);
      progress();
    }
    await Bun.sleep(70);
    expect(currentEffects()?.signal.aborted).toBe(false);
    return "done";
  } });
  expect(await tick()).toBe(true);
  expect(ctx.repo.getJobStatus(job.id)).toBe("succeeded");
});

test("polling scoped reads cannot hide a stalled handler or run its deferred commit", async () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  const job = repo.createJob({ type: "metadata_hydration" });
  const claim = claimJob(repo, job.type)!;
  let committed = false;
  await expect(runJobOperation(repo, { ...claim, stallMs: 100 }, "failed", async scoped => {
    for (let i = 0; i < 5; i++) {
      await Bun.sleep(35);
      scoped.getJob(job.id);
    }
    return () => { committed = true; return { to: "done" }; };
  })).rejects.toThrow(StepDeadlineError);
  expect(committed).toBe(false);
  expect(repo.operations.get(claim.id)?.failure).toBe("operation-stalled");
});

test("a late continuation cannot beat an overdue timer, but a timely scoped handoff still commits", async () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  for (const overdue of [true, false]) {
    const job = repo.createJob({ type: "metadata_hydration" });
    const claim = claimJob(repo, job.type)!;
    const pending = runJobOperation(repo, { ...claim, stallMs: overdue ? 10 : 500 }, "failed", async scoped => {
      if (overdue) Bun.sleepSync(25);
      return () => {
        scoped.setJsonState("handoff", job.id);
        return { to: "done" };
      };
    });
    if (overdue) await expect(pending).rejects.toThrow(StepDeadlineError);
    else await pending;
    expect(repo.getJsonState<number>("handoff")).toBe(overdue ? null : job.id);
  }
});

test("cooperative abort waits for cleanup, keeps the runtime reservation and respects subsequent cancellation", async () => {
  using db = new Database(":memory:");
  const ctx = setup(db);
  const job = ctx.repo.createJob({ type: "metadata_hydration" });
  const id = ctx.repo.getJobExecution(job.id)!.run_id;
  const cleanup = Promise.withResolvers<void>();
  const aborted = Promise.withResolvers<unknown>();
  const runtime = createOperationRuntime({ ...ctx, onLog() {} }, undefined, undefined, {
    stallMs: 30,
    async processJob() {
      const signal = currentEffects()!.signal;
      signal.addEventListener("abort", () => aborted.resolve(signal.reason), { once: true });
      await cleanup.promise;
      effectCheckpoint();
      return "done";
    },
  });
  let stopped = false;
  await runtime.reconcile();
  const stopping = runtime.stop().then(() => { stopped = true; });
  try {
    expect(await aborted.promise).toBeInstanceOf(StepDeadlineError);
    ctx.repo.markJobCancelled(job.id);
    await Bun.sleep(0);
    expect(runtime.diagnostics().reservations).toBe(1);
    expect(ctx.activeLocks.has("job:" + job.id)).toBe(true);
    expect(stopped).toBe(false);
  } finally {
    cleanup.resolve();
    await stopping;
  }
  expect(ctx.repo.operations.get(id)).toMatchObject({ status: "cancelled", failures: 0 });
  expect(ctx.activeLocks.size).toBe(0);
});

test("a late disk probe cannot park or launch an acquisition after its deadline", async () => {
  using db = new Database(":memory:");
  const ctx = setup(db);
  const bookId = ctx.repo.catalog.createBook({ title: "Fixture", author: "Test" }).id;
  const job = ctx.repo.createJob({ type: "acquire", bookId, payload: { bookId }, maxAttempts: 1 });
  const id = ctx.repo.getJobExecution(job.id)!.run_id;
  let fenced = false;
  const tick = operationDispatcher({ ...ctx, onLog() {} }, { stallMs: 35, leaseMs: 240,
    async observeDisk() {
      const signal = currentEffects()!.signal;
      await Bun.sleep(340);
      fenced = signal.aborted && claimJob(new BooksRepo(db), job.type) === null;
      return { state: "known", availableBytes: 0, totalBytes: 100, device: "test", filesystem: "test",
        observedAt: new Date().toISOString(), reason: "test" };
    },
  });
  await expect(tick()).rejects.toThrow(StepDeadlineError);
  expect(fenced).toBe(true);
  expect(ctx.repo.operations.get(id)).toMatchObject({ status: "failed", failure: "operation-stalled", failures: 1 });
});
