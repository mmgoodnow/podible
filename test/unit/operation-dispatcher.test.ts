import { OperationDeferred } from "@podible/operations/store";
import { StoragePressure } from "../../src/media/download-capacity";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { forStateRead } from "../fixtures/inputs";
import { crossSeedCommandSchema, seedCommandHash } from "../../src/media/cross-seed-state";
import { reuseId } from "@podible/application/reuse-command";
import { enqueueReuse } from "../../src/runtime/persistence/engine-reuse";
import { sendPushoverNotification } from "../../src/notify";
import { bookOutcome, failureMessage, jobOutcome } from "../../src/job-outcome";
import { currentEffects } from "../../src/runtime/execution-effects";
import * as openLibrary from "../../src/library/openlibrary";
import { observeJobs } from "../fixtures/worker-observer";
import { mkdtempDisposableSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agentUsagePrometheus, recordAgentUsage } from "../../src/agent-usage";
import { Database } from "bun:sqlite";
import { expect, setSystemTime, spyOn, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createOperationRuntime } from "../../src/worker/operation-runtime";
import { createAdmission } from "../fixtures/job-admission";
import { startOperationWorker } from "../../src/worker/operations";
import { metricsId } from "../../src/db/operations";

function setup(db: Database) {
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const ctx = { db: repo.db, getSettings: () => repo.settings.ensureSettings() };
  return { repo, ctx };
}

test("an absent operation marker cannot be recreated by starting the worker, even on an empty database", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  db.exec("DROP TABLE IF EXISTS operation_cutover");
  expect(() => testStores(db)).toThrow("Unconverted");
  expect(db.query("SELECT 1 FROM sqlite_schema WHERE name='operation_cutover'").get()).toBeNull();
});

test("a fresh database always uses SQLite operations; pre-handoff work is never adopted silently", () => {
  using db = new Database(":memory:");
  using old = new Database(":memory:");
  initializeApplication(old);
  old.exec("DROP TABLE operation_cutover");
  old.exec("CREATE TABLE jobs(type,created_at); INSERT INTO jobs(type,created_at) VALUES ('metadata_hydration','now')");
  expect(() => testStores(old)).toThrow("Unconverted");
  expect(old.query("SELECT type FROM jobs").get()).toEqual({type:"metadata_hydration"});
  initializeApplication(db);
  expect(db.query("SELECT version FROM operation_cutover").values()).toEqual([[1]]);
  const current = testStores(db);
  const job = current.jobs.schedule({ type: "metadata_hydration" });
  const link = current.jobs.getJobExecution(job.id)!;
  expect(current.operations.get(link.run_id)?.status).toBe("ready");
  expect(testStores(db).jobs.listActivityJobs().map(row => row.id)).toEqual([job.id]);
});

test.each(["unregistered", "missing receipt timestamp", "wrong stage", "independent kind"])(
  "refuses application dispatch with %s work before claiming any operations", fault => {
    using db = new Database(":memory:");
    const { repo } = setup(db);
    const job = repo.jobs.schedule({ type: "metadata_hydration" });
    const id = repo.jobs.getJobExecution(job.id)!.run_id;
    if (fault === "unregistered") db.exec("UPDATE operations SET kind='unregistered'");
    if (fault === "missing receipt timestamp") db.exec("UPDATE operations SET created_at=NULL");
    if (fault === "wrong stage") db.exec("UPDATE operations SET stage='observe-transfer'");
    if (fault === "independent kind") db.exec("UPDATE operations SET kind='acquisition'");
    expect(() => testStores(db)).toThrow("Unconverted");
    expect(repo.operations.get(id)?.status).toBe("ready");
  });

test("a cancelled handler still occupies its slot until I/O settles, even after dispatcher replacement", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const settings = repo.settings.ensureSettings();
  Object.assign(settings.movies.seerr, { url: "https://fixture.invalid", apiKey: "fixture" });
  const io = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  const worker = { ...ctx, getSettings: () => settings, activeLocks: new Set<string>(), tvSyncServices: {
    source: {
      async latest() { entered.resolve(); await io.promise; return null; },
      async changes(through: string) { return { requests: [], through }; },
      async request() { throw Error("Unexpected backfill"); },
    },
    catalog: { async resolveSeerr() { throw Error("Unexpected catalog request"); } },
    async enrich() { throw Error("Unexpected enrichment"); },
  } };
  const first = repo.jobs.schedule({ type: "tv_sync" });
  const next = repo.jobs.schedule({ type: "tv_sync" });
  using jobs = observeJobs();
  const dispatcher = () => operationDispatcher(worker);
  const running = dispatcher()();
  const tick = dispatcher();
  try {
    await Promise.race([entered.promise, running.then(() => { throw Error("Missed TV provider"); })]);
    repo.jobs.cancel(first.id);
    expect(await tick()).toBe(false);
    const other = repo.jobs.schedule({ type: "metadata_hydration" });
    expect(await tick()).toBe(true);
    expect(jobs.ids()).toEqual([first.id, other.id]);
  } finally {
    io.resolve();
    await expect(running).rejects.toThrow("exclusive ownership");
  }
  expect(await tick()).toBe(true);
  expect(jobs.ids().at(-1)).toBe(next.id);
  expect(repo.jobs.getJobStatus(next.id)).toBe("succeeded");
  expect(worker.activeLocks.size).toBe(0);
});

test("independent books can use all acquisition slots without double-counting their leases", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const ids = Array.from({ length: acquisitionWork.concurrency + 1 }, (_, i) => {
    const book = repo.catalog.createBook({ title: "Book " + i, author: "Test" });
    const { acquisition } = repo.jobs.admit({ kind: "book", bookId: book.id, formats: ["audio"] }).primary!;
    return "acquisition:" + acquisition.id;
  });
  const io = Promise.withResolvers<void>();
  const tick = operationDispatcher(ctx, { async observeDisk() {
    await io.promise;
    return {state:"known", device:"1", filesystem:"fixture", availableBytes:0, totalBytes:100,
      observedAt:new Date().toISOString(), reason:"Test admission"};
  } });
  const runs = ids.map(() => tick());
  try {
    const statuses = ids.map(id => repo.operations.get(id)!.status);
    expect(statuses.filter(s => s === "running")).toHaveLength(acquisitionWork.concurrency);
    expect(statuses.filter(s => s === "ready")).toHaveLength(1);
  } finally {
    io.resolve();
    await Promise.all(runs);
  }
  expect(await tick()).toBe(true);
  expect(ids.every(id => repo.operations.get(id)?.status === "waiting")).toBe(true);
});

test("maintenance waits for jobs without named resources too", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const job = repo.jobs.schedule({ type: "metadata_hydration" });
  // Another worker has admitted the job but hasn't started it yet.
  const held = createAdmission(repo.db, new Set())()!;
  expect(held.receipt).toBe(job.id);
  const maintenance = repo.jobs.schedule({ type: "tv_reconcile" });
  const tick = operationDispatcher(ctx);
  expect(await tick()).toBe(false);
  repo.jobs.cancel(job.id);
  held.release();
  expect(await tick()).toBe(true);
  expect(repo.jobs.getJobStatus(maintenance.id)).toBe("succeeded");
});

test.each(["tv_reconcile", "full_library_refresh", "torrent_stewardship_collect", "retention_cleanup"] as const)(
  "%s drains sustained arrivals without bypassing cancelled but running I/O", async type => {
    using db = new Database(":memory:");
    const { repo, ctx } = setup(db);
    using root = mkdtempDisposableSync(join(tmpdir(), "dispatcher-"));
    repo.settings.updateSettings({ ...repo.settings.ensureSettings(), libraryRoot: root.path });
    const worker = { ...ctx, activeLocks: new Set<string>(), transferMetricsAdapters: { connection: null },
      stewardshipAdapters: { connection: null, retirement: { daemon: null } } };
    repo.catalog.createBook({ title: "Drain", author: "Fixture" });
    const first = repo.jobs.schedule({ type: "metadata_hydration" });
    using jobs = observeJobs();
    const io = Promise.withResolvers<void>();
    using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockImplementation(async () => {
      await io.promise;
      return {};
    });
    const tick = operationDispatcher(worker);
    const running = tick();
    const exclusive = repo.jobs.schedule({ type });
    try {
      for (let i = 0; i < 5; i++) {
        repo.jobs.schedule({ type: "metadata_hydration" });
        expect(await tick()).toBe(false);
      }
      repo.jobs.cancel(first.id);
      expect(await tick()).toBe(false);
      expect(lookup).toHaveBeenCalledTimes(1);
      expect(jobs.ids()).toEqual([first.id]);
    } finally {
      io.resolve();
      await expect(running).rejects.toThrow("exclusive ownership");
    }
    expect(worker.activeLocks.size).toBe(0);
    // The independent timer must not steal the gap before the next poll.
    const stop = startOperationWorker(worker, () => {});
    await stop();
    expect(repo.operations.get(metricsId)).toBeNull();
    expect(await tick()).toBe(true);
    expect(repo.jobs.getJobStatus(exclusive.id)).toBe("succeeded");
    expect(jobs.ids()).toEqual([first.id, exclusive.id]);
    const before = jobs.started.length;
    expect(await tick()).toBe(true);
    expect(jobs.started).toHaveLength(before + 1);
    expect(jobs.started[before]!.kind).toBe("metadata_hydration");
  });

test("a reuse operation without its receipt cannot enter any binding", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const operationId = crypto.randomUUID();
  const id = reuseId(operationId);
  repo.operations.enqueue(id, "reuse", "run", { operationId });
  using observed = observeJobs();
  await expect(operationDispatcher(ctx)()).rejects.toThrow("Missing reuse operation");
  expect(repo.operations.get(id)).toMatchObject({ status: "ready", lease: null, failures: 0 });
  expect(observed.ids()).toEqual([]);
});

test("a cancelled exclusive turn releases the queue without waiting for unrelated work", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const active = repo.jobs.schedule({ type: "metadata_hydration" });
  const held = createAdmission(repo.db, new Set())()!;
  expect(held.receipt).toBe(active.id);
  const turn = repo.jobs.schedule({ type: "movie_reconcile" });
  repo.jobs.schedule({ type: "tv_reconcile", nextRunAt: new Date(Date.now() + 60_000).toISOString() });
  const next = repo.jobs.schedule({ type: "metadata_hydration" });
  const tick = operationDispatcher(ctx);
  expect(await tick()).toBe(false);
  repo.jobs.cancel(turn.id);
  expect(await tick()).toBe(true);
  expect(repo.jobs.getJobStatus(next.id)).toBe("succeeded");
  expect(repo.jobs.getJobStatus(active.id)).toBe("running");
  held.release();
});

test("the saturated runtime drains every slot before maintenance, then resumes the backlog", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const release: Array<() => void> = [];
  repo.catalog.createBook({ title: "Saturation", author: "Fixture" });
  using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockImplementation(async () => {
    await new Promise<void>(resolve => release.push(resolve));
    return {};
  });
  const runtime = createOperationRuntime(ctx);
  try {
    for (let i = 0; i < 16; i++) {
      repo.jobs.schedule({ type: "metadata_hydration" });
      await runtime.reconcile();
    }
    expect(release).toHaveLength(8);
    const maintenance = repo.jobs.schedule({ type: "retention_cleanup" });
    for (let remaining = 7; remaining >= 0; remaining--) {
      release.shift()!();
      await Bun.sleep(0);
      await runtime.reconcile();
      await Bun.sleep(0);
      expect(runtime.diagnostics().reservations).toBe(remaining);
      expect(repo.jobs.getJobStatus(maintenance.id)).toBe(remaining ? "queued" : "succeeded");
    }
    repo.catalog.createBook({ title: "Backlog", author: "Fixture" });
    await runtime.reconcile();
    await Bun.sleep(0);
    expect(release).toHaveLength(1);
  } finally {
    for (const finish of release) finish();
    await runtime.stop();
  }
});

test("dispatch honors exclusive view repairs, rejects unsupported jobs and stops on shutdown", async () => {
  using db = new Database(":memory:");
  const { ctx, repo } = setup(db);
  let stopping = false;
  const tick = operationDispatcher({ ...ctx, shouldStop: () => stopping });
  for (const type of ["unknown", "download"]) expect(() => repo.jobs.schedule({ type: type as never })).toThrow();
  expect(repo.jobs.listExecutionJobs()).toEqual([]);
  const movie = repo.jobs.schedule({ type: "movie_reconcile" });
  const tv = repo.jobs.schedule({ type: "tv_reconcile" });
  const metadata = repo.jobs.schedule({ type: "metadata_hydration" });
  const held = createAdmission(repo.db, new Set())()!;
  const first = held.claim;
  expect(held.receipt).toBe(movie.id);
  expect(await tick()).toBe(false);
  expect(repo.jobs.cancel(movie.id).status).toBe("cancelled");
  expect(repo.operations.renew(first, 5000)).toBe(false);
  held.release();
  expect(repo.jobs.retry(movie.id).status).toBe("queued");
  stopping = true;
  expect(await tick()).toBe(false);
  stopping = false;
  for (const job of [movie, tv, metadata]) {
    expect(await tick()).toBe(true);
    expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  }
  expect(repo.jobs.listExecutionJobs().every(job => repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
  expect(await tick()).toBe(false);
});

test("pressure and stewardship finish on an isolated worker with no configured client", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const tick = operationDispatcher({ ...ctx, onLog() {}, stewardshipAdapters: { connection: null, retirement: { daemon: null } } });
  for (const type of ["retention_cleanup", "torrent_stewardship_collect"] as const) {
    const job = repo.jobs.schedule({ type, payload: {} });
    expect(await tick()).toBe(true);
    expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  }
});

test("paid calls still count after cancellation and do not leak into unrelated work", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const record = () => recordAgentUsage("book-selection", "responses", "gpt-6-luna", 123, { input: 1000 });
  const tick = operationDispatcher({ ...ctx, onLog() {
    repo.jobs.cancel(job.id);
    record();
  } });
  const job = repo.jobs.schedule({ type: "metadata_hydration" });
  await expect(tick()).rejects.toThrow("Operation lease expired or revoked");
  record();
  expect(repo.jobs.getJobStatus(job.id)).toBe("cancelled");
  expect(agentUsagePrometheus(forStateRead(testStores(db)))).toContain(
    'podible_agent_model_calls_total{workflow="book-selection",api="responses",model="gpt-6-luna"} 1\n');
});

test("an operation cannot be redirected to another binding during admission", async () => {
  for (const kind of ["acquisition","reuse","tv_sync","local_files"] as const) {
    using db = new Database(":memory:");
    const {ctx,repo} = setup(db);
    const job = repo.jobs.schedule({type:"metadata_hydration"});
    const id = repo.jobs.getJobExecution(job.id)!.run_id;
    // Switch the operation kind just as SQLite grants the original lease.
    db.exec(`CREATE TRIGGER misroute AFTER UPDATE OF status ON operations
      WHEN NEW.status='running' BEGIN UPDATE operations SET kind='${kind}' WHERE receipt=${job.id}; END`);
    using jobs = observeJobs();
    await expect(operationDispatcher(ctx)()).rejects.toThrow("exclusive ownership");
    expect(jobs.ids()).toEqual([]);
    expect(repo.operations.get(id)).toMatchObject({
      kind, status: "running", failures: 0, stage: "hydrate", state_json: null,
    });
    expect(repo.operations.get(id)!.lease).not.toBeNull();
  }
});

test("new acquisitions wait under pressure without spending retries, then resume on fresh evidence", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  using root = mkdtempDisposableSync(join(tmpdir(), "pressure-"));
  repo.settings.updateSettings({ ...repo.settings.ensureSettings(), libraryRoot: root.path });
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network call"));
  let free = 1;
  const tick = operationDispatcher(ctx, { observeDisk: async () => ({ state: "known", device: "1", filesystem: "fixture",
    availableBytes: free, totalBytes: 100 * 1024 ** 3, observedAt: new Date().toISOString(), reason: "test" }) });
  const book = repo.catalog.createBook({ title: "Test", author: "Fixture" });
  const { acquisition } = repo.jobs.admit({ kind: "book", bookId: book.id, formats: ["audio"] }).primary!;
  const id = "acquisition:" + acquisition.id;
  const events = () => db.query("SELECT 1 FROM lifecycle_engine_events WHERE acquisition_id=?").all(acquisition.id);
  for (let i = 0; i < 2; i++) {
    expect(await tick()).toBe(true);
    expect(repo.operations.get(id)).toMatchObject({ status: "waiting", stage: "run", failures: 0 });
    expect(events()).toHaveLength(0);
    expect(await tick()).toBe(false);
    repo.operations.wake(id);
  }
  // No providers are configured. Reaching the search is the first actual
  // failure, and the first time the operation should spend a retry.
  free = repo.settings.ensureSettings().retention.minimumFreeBytes;
  await expect(tick()).rejects.toThrow("No indexers are configured");
  expect(events().length).toBeGreaterThan(0);
  expect(repo.operations.get(id)).toMatchObject({ status: "ready", failures: 1 });
  expect(offline).not.toHaveBeenCalled();
});

test("a cooldown and a storage wait survive restart without changing the retry budget", async () => {
  using dir = mkdtempDisposableSync(join(tmpdir(), "deferred-operation-"));
  const file = join(dir.path, "app.sqlite");
  let id: string;
  {
    using db = new Database(file);
    const { repo } = setup(db);
    const receipt = repo.jobs.schedule({ type: "metadata_hydration", maxAttempts: 2 });
    id = repo.jobs.getJobExecution(receipt.id)!.run_id;
  }
  const first = new Error("genuine first failure");
  const last = new Error("genuine last failure");
  const next = async (outcome: Error, due?: number) => {
    using db = new Database(file);
    const { repo, ctx } = setup(db);
    const tick = operationDispatcher({ ...ctx, onLog() { throw outcome; } });
    if (due !== undefined) {
      setSystemTime(due - 1);
      expect(await tick()).toBe(false);
      setSystemTime(due);
    }
    if (outcome === first || outcome === last) await expect(tick()).rejects.toBe(outcome);
    else expect(await tick()).toBe(true);
    const row = repo.operations.get(id)!;
    expect(row.lease).toBeNull();
    return row;
  };
  try {
    setSystemTime(Date.now());
    const failed = await next(first);
    expect(failed).toMatchObject({ status: "ready", failures: 1 });
    const held = await next(new OperationDeferred(90_000), failed.due_ms);
    expect(held).toMatchObject({ status: "ready", failures: 1, failure: failed.failure, due_ms: failed.due_ms + 90_000 });
    const blocked = await next(new StoragePressure(), held.due_ms);
    expect(blocked).toMatchObject({ status: "waiting", failures: 1, failure: failed.failure, due_ms: held.due_ms + 60_000 });
    expect(await next(last, blocked.due_ms)).toMatchObject({ status: "failed", failures: 2 });
  } finally { setSystemTime(); }
});

test("recovery messages are available only on terminal failure and honor dry run", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const settings = repo.settings.ensureSettings();
  settings.notifications.delivery = "dry-run";
  settings.notifications.pushover = { lifecycleEnabled: false, enabled: true, apiToken: "test", userKey: "test" };
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network call"));
  const tick = operationDispatcher({ ...ctx, onLog() { throw Error("private diagnostic detail"); } });
  const receipt = repo.jobs.schedule({ type: "metadata_hydration", maxAttempts: 2 });
  await expect(tick()).rejects.toThrow("private diagnostic detail");
  expect(failureMessage(repo.jobs.getJob(receipt.id)!)).toBeNull();
  db.run("UPDATE operations SET due_ms=0 WHERE receipt=?", [receipt.id]);
  await expect(tick()).rejects.toThrow("private diagnostic detail");
  const message = failureMessage(repo.jobs.getJob(receipt.id)!)!;
  expect(message).toBeString();
  expect(message).not.toContain("private diagnostic detail");
  expect(await sendPushoverNotification(settings, { title: "Operation failed", message }))
    .toEqual({ delivered: false, reason: "dry_run" });
  expect(offline).not.toHaveBeenCalled();
  expect(await tick()).toBe(false);
});

test("retiring a job handler preserves completed history but cannot hide unfinished or misbound work", () => {
  using db = new Database(":memory:");
  const {repo} = setup(db);
  const job = repo.jobs.schedule({type:"retention_cleanup"});
  const original = repo.jobs.getJobExecution(job.id)!.run_id!;
  const retired = original;
  db.run("UPDATE operations SET kind='retired' WHERE receipt=?", [job.id]);
  expect(() => testStores(db)).toThrow("Unconverted");
  db.run("UPDATE operations SET status='done' WHERE id=?", [retired]);
  expect(testStores(db).jobs.getJobStatus(job.id)).toBe("succeeded");
  db.run("UPDATE operations SET kind='tv_sync',status='ready' WHERE id=?", [retired]);
  expect(() => testStores(db)).toThrow("Unconverted");
});

test.each(["unknown", "renamed", "wrong-input", "wrong-stage"])(
  "refuses to strand a standalone %s operation after conversion", fault => {
    using db = new Database(":memory:");
    const { repo } = setup(db);
    const command = crossSeedCommandSchema.parse({
      operationId: crypto.randomUUID(), scope: { media: "audio", targetId: 2 }, releaseId: 1,
    });
    enqueueReuse(db, { command, commandHash: seedCommandHash(command), createdAt: new Date().toISOString(), offerKey: "fixture" });
    const id = reuseId(command.operationId);
    expect(() => testStores(db)).not.toThrow();
    if (fault === "unknown") repo.operations.enqueue("future", "unknown", "scan", {});
    if (fault === "renamed") db.exec("UPDATE operations SET id='reuse:' || lower(hex(randomblob(32)))");
    if (fault === "wrong-input") db.exec("UPDATE operations SET input_json=json_set(input_json,'$.acquisitionId',20)");
    if (fault === "wrong-stage") db.exec("UPDATE operations SET stage='scan'");
    expect(() => testStores(db)).toThrow("Unconverted");
    if (fault !== "renamed") expect(repo.operations.get(id)?.status).toBe("ready");
  });

test("a real operation persists only the safe cause and reports the same outcome across surfaces", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const job = repo.jobs.schedule({ type: "metadata_hydration", maxAttempts: 2 });
  const tick = operationDispatcher({ ...ctx, onLog() {
    throw new Error("HTTP 429 https://fixture.invalid/?key=private");
  } });
  for (const terminal of [false, true]) {
    await expect(tick()).rejects.toThrow("HTTP 429");
    const row = repo.jobs.getJob(job.id)!;
    expect(row.error).toBe("provider-cooldown");
    const activity = jobOutcome(row);
    expect(activity.recovery).toBe(terminal ? "manual-retry" : "automatic-retry");
    const book = bookOutcome(row, false);
    expect(book.state).toBe(terminal ? "needs_attention" : "waiting_provider");
    expect(failureMessage(row)).toBe(terminal ? activity.error!.message : null);
    if (terminal) expect(book.message).toBe(failureMessage(row)!);
    expect(JSON.stringify([activity, book])).not.toContain("private");
    db.exec("UPDATE operations SET due_ms=0 WHERE status='ready'");
  }
});

test("stale failures do not survive cancellation, completion or a pending retry", () => {
  const evidence = { type: "acquire" as const, error: "HTTP 401", next_run_at: new Date(12000).toISOString() };
  for (const status of ["cancelled", "succeeded"] as const)
    expect(jobOutcome({ ...evidence, status }, 10)).toMatchObject({ error: null, nextWakeAt: null });
  using db = new Database(":memory:");
  const { repo } = setup(db);
  const receipt = repo.jobs.schedule({ type: "metadata_hydration", maxAttempts: 1 });
  const ticket = createAdmission(db, new Set())()!;
  try {
    repo.operations.advance(ticket.claim, () => ({ to: "retry", limit: 1, reason: "provider-configuration", at: Date.now() }));
  } finally { ticket.release(); }
  expect(jobOutcome(repo.jobs.getJob(receipt.id)!)).toMatchObject({ status: "failed", error: { code: "provider-configuration" } });
  expect(jobOutcome(repo.jobs.retry(receipt.id))).toEqual({
    error: null, nextWakeAt: null, recovery: "queued", status: "queued",
  });
  expect(bookOutcome({ type: "acquire", status: "queued", error: null, next_run_at: evidence.next_run_at }, true, 10).state).toBe("waiting_provider");
});

test("a job cannot save a resume step belonging to another machine", () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  repo.jobs.schedule({ type: "metadata_hydration" });
  const admission = createAdmission(repo.db, new Set())()!;
  const { claim } = admission;
  const ops = repo.operations;
  expect(() => ops.checkpoint(claim, {}, "inspect")).toThrow("stage");
  expect(() => ops.advance(claim, () => ({ to: "ready", stage: "inspect" }))).toThrow("stage");
  expect(ops.get(claim.id)).toEqual(claim);
  admission.release();
});

test("ownership loss aborts cooperative I/O without retrying a cancelled job", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  repo.catalog.createBook({ title: "Cancellation", author: "Fixture" });
  const job = repo.jobs.schedule({ type: "metadata_hydration" });
  const id = repo.jobs.getJobExecution(job.id)!.run_id;
  let aborted = false;
  using provider = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockImplementation(async () => {
    const signal = currentEffects()!.signal;
    repo.jobs.cancel(job.id);
    await Promise.race([new Promise<void>(resolve => signal.addEventListener("abort", () => {
      aborted = true;
      resolve();
    }, { once: true })), Bun.sleep(1000)]);
    return {};
  });
  await expect(operationDispatcher(ctx, { leaseMs: 300 })()).rejects.toThrow("exclusive ownership");
  expect(aborted).toBe(true);
  expect(repo.operations.get(id)).toMatchObject({ status: "cancelled", failures: 0 });
});

test("a scheduled start survives reopen, duplicate enqueue and unrelated wakes", async () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  const nextRunAt = new Date(Date.now() + 60_000).toISOString();
  const request = { type: "metadata_hydration", idempotencyKey: "scheduled" } as const;
  const job = repo.jobs.schedule({ ...request, nextRunAt });
  expect(job.next_run_at).toBe(nextRunAt);
  const reopened = testStores(db);
  const tick = operationDispatcher({ db: reopened.db, getSettings: () => reopened.settings.ensureSettings() });
  expect(reopened.jobs.schedule(request).id).toBe(job.id);
  const id = reopened.jobs.getJobExecution(job.id)!.run_id;
  reopened.operations.wake(id);
  expect(await tick()).toBe(false);
  expect(reopened.jobs.getJob(job.id)?.next_run_at).toBe(nextRunAt);
  db.query("UPDATE operations SET due_ms=? WHERE id=?").run(Date.now(), id);
  expect(await tick()).toBe(true);
  expect(reopened.jobs.getJobStatus(job.id)).toBe("succeeded");
  expect(reopened.jobs.listExecutionJobs().every(job => reopened.jobs.getJobExecution(job.id) !== null)).toBe(true);
  expect(() => reopened.jobs.schedule({ type: "metadata_hydration", nextRunAt: "never" })).toThrow("schedule");
  expect(db.query("SELECT id FROM operation_receipts").all()).toEqual([{ id: job.id }]);
});
