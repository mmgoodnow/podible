import { JobStore } from "../../src/db/job-store";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { settings as settingsStore } from "../../src/runtime/persistence/accounts";
import { forStartCrossSeedBackfill } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import { mkdtempDisposableSync, realpathSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import {
  currentEffects, effectCheckpoint, effectPhase, executionDiagnostics, StepDeadlineError,
} from "../../src/runtime/execution-effects";
import { createAdmission } from "../../src/worker/operation-admission";
import * as openLibrary from "../../src/library/openlibrary";
import { startCrossSeedBackfill } from "../../src/media/cross-seed-backfill";
import { key } from "../../src/media/backfill-progress";
import { fixtureServices } from "../fixtures/tv-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createOperationRuntime } from "../../src/worker/operation-runtime";

function setup(db: Database) {
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  return { repo, ctx: { db, getSettings: () => repo.settings.ensureSettings(), activeLocks: new Set<string>() } };
}

test.each(["resolve", "reject"])("idle abort fences late %s and renews until the writer exits", async settlement => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const { activeLocks } = ctx;
  using temp = mkdtempDisposableSync(join(tmpdir(), "idle-abort-"));
  const settings = repo.settings.ensureSettings();
  settings.tv.managedRoot = realpathSync(temp.path);
  settings.tv.plexViewPath = "/data/views/plex/tv";
  repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer" });
  repo.tv.requestSeasons(user.id, fixtureTvEntry(), settings.movies.qualityPolicy, [1]);
  const { services } = fixtureServices(settings.tv.managedRoot);
  const job = repo.jobs.createJob({ type: "tv_reconcile", maxAttempts: 2 });
  const id = repo.jobs.getJobExecution(job.id)!.run_id;
  const release = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  let settled = false;
  let refused: unknown;
  using scope = spyOn(JobStore.prototype, "guarded");
  services.library.scan = async () => {
    const scoped = scope.mock.results[0]!.value;
    if (!(scoped instanceof JobStore)) throw Error("Missing scoped writer");
    const writer = settingsStore(db, scoped.writeFence(db));
    entered.resolve();
    await release.promise;
    try { writer.setJsonState("too-late", true); } catch (error) { refused = error; }
    if (settlement === "reject") throw new Error("HTTP 401 private provider response");
  };
  const tick = operationDispatcher({ ...ctx, tvServices: services }, { leaseMs: 240, stallMs: 35 });
  const pending = tick().catch(error => error).finally(() => { settled = true; });
  const initial = repo.operations.get(id)!;
  try {
    await Promise.race([entered.promise, pending.then(error => { throw error; })]);
    await Bun.sleep(340);
    expect(settled).toBe(false);
    expect(executionDiagnostics().find(effect => effect.runId === id)).toMatchObject({ aborted: true, stalled: true });
    expect(activeLocks.has("*")).toBe(true);
    expect(await tick()).toBe(false);
    const current = repo.operations.get(id)!;
    expect(current).toMatchObject({ status: "running", lease: initial.lease, failures: 0 });
    expect(current.due_ms).toBeGreaterThan(initial.due_ms);
    // Independent admission cannot rely on this dispatcher's in-memory locks.
    expect(createAdmission(db, new Set())()).toBeNull();
  } finally {
    release.resolve();
    await pending;
  }
  expect(await pending).toBeInstanceOf(StepDeadlineError);
  expect(refused).toBeInstanceOf(StepDeadlineError);
  expect(repo.settings.getJsonState("too-late")).toBeNull();
  expect(activeLocks.size).toBe(0);
  expect(executionDiagnostics()).toEqual([]);
  expect(repo.operations.get(id)).toMatchObject({ status: "ready", failures: 1, failure: "operation-stalled", lease: null });
  expect(await tick()).toBe(false);
});

test("phases, checkpoints and durable receipts extend the inactivity budget across multiple deadlines", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const job = repo.jobs.createJob({ type: "indexer_feed_sync" });
  const id = repo.jobs.getJobExecution(job.id)!.run_id;
  const sources = ["first", "second"].map(name => ({ name, baseUrl: "https://" + name + ".invalid/api", apiKey: "fixture" }));
  let pages = 0;
  const tick = operationDispatcher({ ...ctx, async indexerFeedSources() {
    for (const progress of [effectCheckpoint, () => effectPhase("next")]) {
      await Bun.sleep(70);
      progress();
    }
    await Bun.sleep(70);
    return sources;
  }, indexerFeedGateway: { async page() {
    await Bun.sleep(70);
    expect(currentEffects()?.signal.aborted).toBe(false);
    if (++pages === 2) {
      const saved = JSON.parse(repo.operations.get(id)!.state_json!);
      expect(Object.values(saved.feeds)).toEqual(["committed"]);
    }
    return { results: [], count: 0, total: 0, offset: 0 };
  } } }, { stallMs: 120 });
  expect(await tick()).toBe(true);
  expect(pages).toBe(2);
  expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
});

test("polling scoped reads cannot hide a stalled handler or run its deferred commit", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const book = repo.catalog.createBook({ title: "Poll", author: "Fixture" });
  const edition = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
  repo.assets.addAsset({ bookId: book.id, manifestationId: edition.id, kind: "single", mime: "audio/mp4",
    totalSize: 8, files: [{ path: "/fixture/poll", size: 8, start: 0, end: 8, durationMs: 1000 }] });
  const requestId = crypto.randomUUID();
  const { jobId } = startCrossSeedBackfill(forStartCrossSeedBackfill(repo), { requestId });
  expect(await operationDispatcher(ctx)()).toBe(true);
  const id = repo.jobs.getJobExecution(jobId)!.run_id;
  expect(repo.operations.get(id)!.stage).toBe("providers");
  using scope = spyOn(JobStore.prototype, "guarded");
  const reads: number[] = [];
  const tick = operationDispatcher(ctx, { stallMs: 100, backfill: { async sources() {
    const scoped = scope.mock.results[0]!.value;
    if (!(scoped instanceof JobStore)) throw Error("Missing scoped reader");
    for (let i = 0; i < 5; i++) {
      await Bun.sleep(35);
      reads.push(scoped.getJob(jobId)!.id);
    }
    return [];
  } } });
  await expect(tick()).rejects.toThrow(StepDeadlineError);
  expect(reads).toEqual(Array(5).fill(jobId));
  expect(repo.settings.getJsonState(key(requestId))).toMatchObject({ status: "running", jobId });
  expect(repo.operations.get(id)?.failure).toBe("operation-stalled");
});

test("a late continuation cannot beat an overdue timer, but a timely scoped handoff still commits", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const requestId = crypto.randomUUID();
  const { jobId } = startCrossSeedBackfill(forStartCrossSeedBackfill(repo), { requestId });
  expect(await operationDispatcher(ctx)()).toBe(true);
  const id = repo.jobs.getJobExecution(jobId)!.run_id;
  for (const overdue of [true, false]) {
    if (!overdue)
      expect(db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready' AND failure='operation-stalled'", [id]).changes).toBe(1);
    expect(repo.operations.get(id)!.stage).toBe("providers");
    // With an empty inventory the operation immediately hands off a deferred
    // summary writer. Block the event loop before its continuation can run.
    const pending = operationDispatcher(ctx, { stallMs: overdue ? 10 : 500 })();
    if (overdue) Bun.sleepSync(25);
    if (overdue) await expect(pending).rejects.toThrow(StepDeadlineError);
    else expect(await pending).toBe(true);
    expect(repo.settings.getJsonState(key(requestId))).toMatchObject({ jobId, status: overdue ? "running" : "completed" });
    expect(repo.operations.get(id)?.status).toBe(overdue ? "ready" : "done");
  }
});

test("cooperative abort waits for cleanup, keeps the runtime reservation and respects subsequent cancellation", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const job = repo.jobs.createJob({ type: "metadata_hydration" });
  const id = repo.jobs.getJobExecution(job.id)!.run_id;
  const cleanup = Promise.withResolvers<void>();
  const aborted = Promise.withResolvers<unknown>();
  repo.catalog.createBook({ title: "Abort", author: "Fixture" });
  using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockImplementation(async () => {
    const signal = currentEffects()!.signal;
    signal.addEventListener("abort", () => aborted.resolve(signal.reason), { once: true });
    await cleanup.promise;
    effectCheckpoint();
    return {};
  });
  const runtime = createOperationRuntime({ ...ctx, onLog() {} }, undefined, undefined, { stallMs: 30 });
  let stopped = false;
  await runtime.reconcile();
  const stopping = runtime.stop().then(() => { stopped = true; });
  try {
    expect(await aborted.promise).toBeInstanceOf(StepDeadlineError);
    repo.jobs.markJobCancelled(job.id);
    await Bun.sleep(0);
    expect(runtime.diagnostics().reservations).toBe(1);
    expect(ctx.activeLocks.has("job:" + job.id)).toBe(true);
    expect(stopped).toBe(false);
  } finally {
    cleanup.resolve();
    await stopping;
  }
  expect(repo.operations.get(id)).toMatchObject({ status: "cancelled", failures: 0 });
  expect(ctx.activeLocks.size).toBe(0);
});

test("a late disk probe cannot park or launch an acquisition after its deadline", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const bookId = repo.catalog.createBook({ title: "Fixture", author: "Test" }).id;
  const { acquisition } = repo.jobs.admit({ kind: "book", bookId, formats: ["ebook"] }).primary!;
  const id = "acquisition:" + acquisition.id;
  // Exercise the last attempt of the independent operation's retry budget.
  expect(db.run("UPDATE operations SET failures=4 WHERE id=? AND status='ready'", [id]).changes).toBe(1);
  let fenced = false;
  const tick = operationDispatcher({ ...ctx, onLog() {} }, { stallMs: 35, leaseMs: 240,
    async observeDisk() {
      const signal = currentEffects()!.signal;
      const before = repo.operations.get(id)!;
      await Bun.sleep(340);
      const after = repo.operations.get(id)!;
      const competing = repo.operations.claimIndependent(acquisitionWork, id);
      fenced = signal.reason instanceof StepDeadlineError && competing === null &&
        before.lease !== null && after.lease === before.lease && after.due_ms > before.due_ms;
      return { state: "known", availableBytes: 0, totalBytes: 100, device: "test", filesystem: "test",
        observedAt: new Date().toISOString(), reason: "test" };
    },
  });
  await expect(tick()).rejects.toThrow(StepDeadlineError);
  expect(fenced).toBe(true);
  expect(repo.operations.get(id)).toMatchObject({ status: "failed", failure: "operation-stalled", failures: 5, lease: null });
  expect(ctx.activeLocks.size).toBe(0);
  expect(db.query("SELECT 1 FROM lifecycle_engine_events WHERE acquisition_id=?").all(acquisition.id)).toEqual([]);
});
