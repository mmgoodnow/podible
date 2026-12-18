import { bookOutcome, failureMessage, jobOutcome } from "../../src/job-outcome";
import { currentEffects } from "../../src/runtime/execution-effects";
import { runJobOperation } from "../../src/worker/job-operation";
import { agentUsagePrometheus, recordAgentUsage } from "../../src/agent-usage";
import { scheduleBookCopies } from "../../src/media/reuse-dispatch";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { BooksRepo } from "../../src/repo";
import { machineHandlers, operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createOperationRuntime } from "../../src/worker/operation-runtime";
import { claimJob } from "../../src/worker/operation-admission";
import { startOperationWorker } from "../../src/worker/operations";
import { metricsId } from "../../src/db/operations";

function setup(db: Database) {
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  const ctx = { repo, getSettings: () => repo.getSettings() };
  return { repo, ctx };
}

test("an absent operation marker cannot be recreated by starting the worker, even on an empty database", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  db.exec("DROP TABLE IF EXISTS operation_cutover");
  expect(() => new BooksRepo(db)).toThrow("Unconverted");
  expect(db.query("SELECT 1 FROM sqlite_schema WHERE name='operation_cutover'").get()).toBeNull();
});

test("a fresh database always uses SQLite operations; pre-handoff work is never adopted silently", () => {
  using db = new Database(":memory:");
  using old = new Database(":memory:");
  installPreCutoverSchema(old);
  old.exec("INSERT INTO jobs(type,created_at) VALUES ('metadata_hydration','now')");
  expect(() => new BooksRepo(old)).toThrow("Unconverted");
  expect(old.query("SELECT type FROM jobs").get()).toEqual({type:"metadata_hydration"});
  initializeApplication(db);
  expect(db.query("SELECT version FROM operation_cutover").values()).toEqual([[1]]);
  const current = new BooksRepo(db);
  const job = current.createJob({ type: "metadata_hydration" });
  const link = current.getJobExecution(job.id)!;
  expect(current.operations.get(link.run_id)?.status).toBe("ready");
  expect(new BooksRepo(db).listActivityJobs().map(row => row.id)).toEqual([job.id]);
});

test.each(["foreign", "owner", "command", "orphan", "generation", "input", "extended", "boolean", "stage"])(
  "refuses application dispatch with %s work before claiming any jobs", fault => {
    using db = new Database(":memory:");
    const { repo } = setup(db);
    const job = repo.createJob({ type: "metadata_hydration" });
    const id = repo.getJobExecution(job.id)!.run_id;
    if (fault === "foreign") db.exec("UPDATE job_executions SET run_id='reflow'");
    if (fault === "owner") db.exec("UPDATE job_executions SET owner_token='another-worker'");
    if (fault === "command") db.exec("INSERT INTO job_commands(job_id,kind,generation,created_at) SELECT id,'cancel',execution_generation,created_at FROM jobs");
    if (fault === "orphan") db.exec("DELETE FROM jobs");
    if (fault === "generation") db.exec("UPDATE jobs SET execution_generation=1");
    if (fault === "extended") db.exec("UPDATE operations SET input_json=json_set(input_json,'$.extra',0)");
    if (fault === "boolean") db.exec("UPDATE operations SET input_json=json_set(input_json,'$.v',json('true'))");
    if (fault === "stage") db.exec("UPDATE operations SET stage='observe-transfer'");
    if (fault === "input") db.exec("UPDATE operations SET input_json='{}'");
    expect(() => new BooksRepo(db)).toThrow("Unconverted");
    expect(repo.operations.get(id)?.status).toBe("ready");
  });

test("a cancelled handler still occupies its slot until I/O settles, even after dispatcher replacement", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const worker = { ...ctx, activeLocks: new Set<string>() };
  const first = repo.createJob({ type: "tv_sync" });
  const next = repo.createJob({ type: "tv_sync" });
  const io = Promise.withResolvers<void>();
  const started: number[] = [];
  const dispatcher = () => operationDispatcher(worker, { async processJob(_, job) {
    started.push(job.id);
    if (job.id === first.id) await io.promise;
    return "done";
  } });
  const running = dispatcher()();
  const tick = dispatcher();
  try {
    repo.markJobCancelled(first.id);
    expect(await tick()).toBe(false);
    repo.createJob({ type: "metadata_hydration" });
    expect(await tick()).toBe(true);
    expect(started).not.toContain(next.id);
  } finally {
    io.resolve();
    await expect(running).rejects.toThrow("lease");
  }
  expect(await tick()).toBe(true);
  expect(started.at(-1)).toBe(next.id);
  expect(worker.activeLocks.size).toBe(0);
});

test("independent books can use all four writer slots without double-counting their leases", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const jobs = Array.from({ length: 5 }, (_, i) => {
    const book = repo.catalog.createBook({ title: "Book " + i, author: "Test" });
    return repo.createJob({ type: "acquire", bookId: book.id, payload: { bookId: book.id } });
  });
  const io = Promise.withResolvers<void>();
  const tick = operationDispatcher(ctx, { async observeDisk() {
    await io.promise;
    return {state:"known", device:"1", filesystem:"fixture", availableBytes:0, totalBytes:100,
      observedAt:new Date().toISOString(), reason:"Test admission"};
  } });
  const runs = jobs.map(() => tick());
  try {
    const statuses = jobs.map(job => repo.getJobStatus(job.id));
    expect(statuses.filter(s => s === "running")).toHaveLength(4);
    expect(statuses.filter(s => s === "queued")).toHaveLength(1);
  } finally {
    io.resolve();
    await Promise.all(runs);
  }
  expect(await tick()).toBe(true);
  expect(jobs.every(job => repo.operations.get(repo.getJobExecution(job.id)!.run_id)?.status === "waiting")).toBe(true);
});

test("maintenance waits for jobs without named resources too", () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  const job = repo.createJob({ type: "metadata_hydration" });
  expect(claimJob(repo, "metadata_hydration")).not.toBeNull();
  repo.createJob({ type: "tv_reconcile" });
  expect(claimJob(repo, "tv_reconcile")).toBeNull();
  repo.markJobCancelled(job.id);
  expect(claimJob(repo, "tv_reconcile")).not.toBeNull();
});

test.each(["tv_reconcile", "full_library_refresh", "torrent_stewardship_collect", "torrent_reuse"] as const)(
  "%s drains sustained arrivals without bypassing cancelled but running I/O", async type => {
    using db = new Database(":memory:");
    const { repo, ctx } = setup(db);
    const worker = { ...ctx, activeLocks: new Set<string>(), transferMetricsAdapters: { connection: null } };
    const first = repo.createJob({ type: "metadata_hydration" });
    const started: number[] = [];
    let release!: () => void;
    const io = new Promise<void>(resolve => { release = resolve; });
    const tick = operationDispatcher(worker, { async processJob(_, job) {
      started.push(job.id);
      if (job.id === first.id) await io;
      return "done";
    } });
    const running = tick();
    // A missing reuse receipt is also an exclusive fallback, not a static job flag.
    const exclusive = repo.createJob(type === "torrent_reuse"
      ? { type, payload: { operationId: crypto.randomUUID() }, maxAttempts: 1 }
      : { type });
    try {
      for (let i = 0; i < 5; i++) {
        repo.createJob({ type: "metadata_hydration" });
        expect(await tick()).toBe(false);
      }
      repo.markJobCancelled(first.id);
      expect(await tick()).toBe(false);
      expect(started).toEqual([first.id]);
    } finally {
      release();
      await expect(running).rejects.toThrow("lease");
    }
    expect(worker.activeLocks.size).toBe(0);
    // The independent timer must not steal the gap before the next poll.
    const stop = startOperationWorker(worker, () => {});
    await stop();
    expect(repo.operations.get(metricsId)).toBeNull();
    if (type === "torrent_reuse") {
      // The seed machine must take its turn, then fail closed on the absent receipt.
      await expect(tick()).rejects.toThrow("Unknown reuse execution");
      expect(repo.getJobStatus(exclusive.id)).toBe("failed");
      expect(started).toEqual([first.id]);
    } else {
      expect(await tick()).toBe(true);
      expect(started).toEqual([first.id, exclusive.id]);
    }
    const before = started.length;
    expect(await tick()).toBe(true);
    expect(started).toHaveLength(before + 1);
  });

test("a cancelled exclusive turn releases the queue without waiting for unrelated work", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const active = repo.createJob({ type: "metadata_hydration" });
  expect(claimJob(repo, active.type)).not.toBeNull();
  const turn = repo.createJob({ type: "movie_reconcile" });
  repo.createJob({ type: "tv_reconcile", nextRunAt: new Date(Date.now() + 60_000).toISOString() });
  const next = repo.createJob({ type: "metadata_hydration" });
  const tick = operationDispatcher(ctx, { async processJob() { return "done"; } });
  expect(await tick()).toBe(false);
  repo.markJobCancelled(turn.id);
  expect(await tick()).toBe(true);
  expect(repo.getJobStatus(next.id)).toBe("succeeded");
  expect(repo.getJobStatus(active.id)).toBe("running");
});

test("the saturated runtime drains every slot before maintenance, then resumes the backlog", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const release: Array<() => void> = [];
  const runtime = createOperationRuntime(ctx, undefined, undefined, {
    async processJob(_, job) {
      if (job.type === "metadata_hydration") await new Promise<void>(resolve => release.push(resolve));
      return "done";
    },
  });
  try {
    for (let i = 0; i < 16; i++) {
      repo.createJob({ type: "metadata_hydration" });
      await runtime.reconcile();
    }
    expect(release).toHaveLength(8);
    const maintenance = repo.createJob({ type: "retention_cleanup" });
    for (let remaining = 7; remaining >= 0; remaining--) {
      release.shift()!();
      await Bun.sleep(0);
      await runtime.reconcile();
      await Bun.sleep(0);
      expect(runtime.diagnostics().reservations).toBe(remaining);
      expect(repo.getJobStatus(maintenance.id)).toBe(remaining ? "queued" : "succeeded");
    }
    await runtime.reconcile();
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
  expect(() => repo.createJob({ type: "unknown" as never })).toThrow("Unsupported");
  expect(repo.listExecutionJobs()).toEqual([]);
  const movie = repo.createJob({ type: "movie_reconcile" });
  const tv = repo.createJob({ type: "tv_reconcile" });
  const metadata = repo.createJob({ type: "metadata_hydration" });
  const first = claimJob(repo, "movie_reconcile")!;
  expect(await tick()).toBe(false);
  expect(repo.markJobCancelled(movie.id).status).toBe("cancelled");
  expect(repo.operations.renew(first, 5000)).toBe(false);
  expect(repo.retryJob(movie.id).status).toBe("queued");
  stopping = true;
  expect(await tick()).toBe(false);
  stopping = false;
  for (const job of [movie, tv, metadata]) {
    expect(await tick()).toBe(true);
    expect(repo.getJobStatus(job.id)).toBe("succeeded");
  }
  expect(repo.listExecutionJobs().every(job => repo.getJobExecution(job.id) !== null)).toBe(true);
  expect(await tick()).toBe(false);
});

test("pressure and stewardship finish on an isolated worker with no configured client", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const tick = operationDispatcher({ ...ctx, onLog() {}, stewardshipAdapters: { connection: null, retirement: { daemon: null } } });
  for (const type of ["retention_cleanup", "torrent_stewardship_collect"] as const) {
    const job = repo.createJob({ type, payload: {} });
    expect(await tick()).toBe(true);
    expect(repo.getJob(job.id)?.status).toBe("succeeded");
  }
});

test("paid calls still count after cancellation and do not leak into unrelated work", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const record = () => recordAgentUsage("book-selection", "responses", "gpt-6-luna", 123, { input: 1000 });
  const tick = operationDispatcher({ ...ctx, onLog() {
    repo.markJobCancelled(job.id);
    record();
  } });
  const job = repo.createJob({ type: "metadata_hydration" });
  await expect(tick()).rejects.toThrow("lease");
  record();
  expect(repo.getJobStatus(job.id)).toBe("cancelled");
  expect(agentUsagePrometheus(new BooksRepo(db))).toContain(
    'podible_agent_model_calls_total{workflow="book-selection",api="responses",model="gpt-6-luna"} 1\n');
});

test("acquisition adapters cannot consume another route's lease", async () => {
  using db = new Database(":memory:");
  const {ctx,repo} = setup(db);
  const handlers = machineHandlers(ctx);
  repo.createJob({type:"metadata_hydration"});
  const claim = claimJob(repo,"metadata_hydration")!;
  for (const kind of ["acquire","download","item_lifecycle","movie_acquire","tv_acquire"] as const) {
    await expect(handlers[kind](claim)).rejects.toThrow("does not match its handler");
    expect(repo.operations.get(claim.id)).toEqual(claim);
  }
});

test("new acquisitions wait under pressure without spending retries, then resume on fresh evidence", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  let free = 1;
  const tick = operationDispatcher(ctx, { observeDisk: async () => ({ state: "known", device: "1", filesystem: "fixture",
    availableBytes: free, totalBytes: 100 * 1024 ** 3, observedAt: new Date().toISOString(), reason: "test" }) });
  const book = repo.catalog.createBook({ title: "Test", author: "Fixture" });
  const job = repo.createJob({ type: "acquire", bookId: book.id, maxAttempts: 1, payload: { bookId: book.id + 1 } });
  const id = repo.getJobExecution(job.id)!.run_id;
  for (let i = 0; i < 2; i++) {
    expect(await tick()).toBe(true);
    expect(repo.operations.get(id)).toMatchObject({ status: "waiting", stage: "select", failures: 0 });
    expect(await tick()).toBe(false);
    db.exec("UPDATE operations SET due_ms=0 WHERE status='waiting'");
  }
  free = repo.getSettings().retention.minimumFreeBytes;
  await expect(tick()).rejects.toThrow("Book request changed");
  expect(repo.getJobStatus(job.id)).toBe("failed");
});

test("requested recovery alerts fire only after terminal failure and honor dry run", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const settings = repo.getSettings();
  settings.notifications.delivery = "dry-run";
  settings.notifications.pushover = { lifecycleEnabled: false, enabled: true, apiToken: "test", userKey: "test" };
  const logs: string[] = [];
  const tick = operationDispatcher({ ...ctx, getSettings: () => settings, onLog(line) { logs.push(line); } });
  const book = repo.catalog.createBook({ title: "Test", author: "Fixture" });
  const job = repo.createJob({ type: "acquire", bookId: book.id, maxAttempts: 2,
    payload: { bookId: book.id + 1, notifyOnFailure: true, media: ["audio"] } });
  const alerts = () => logs.filter(line => line.includes("skipped reason=dry_run"));
  await expect(tick()).rejects.toThrow("Book request changed");
  expect(repo.getJobStatus(job.id)).toBe("queued");
  expect(alerts()).toHaveLength(0);
  db.exec("UPDATE operations SET due_ms=0 WHERE status='ready'");
  await expect(tick()).rejects.toThrow("Book request changed");
  expect(repo.getJobStatus(job.id)).toBe("failed");
  expect(await tick()).toBe(false);
  expect(alerts()).toHaveLength(1);
  expect(logs.join(" ")).not.toContain("Book request changed");
});

test("retiring a job handler preserves completed history but cannot hide unfinished or misbound work", () => {
  using db = new Database(":memory:");
  const {repo} = setup(db);
  const job = repo.createJob({type:"retention_cleanup"});
  const original = repo.getJobExecution(job.id)!.run_id!;
  const retired = original.replace("retention_cleanup","retired");
  db.transaction(() => {
    db.exec("PRAGMA defer_foreign_keys=ON");
    db.run("UPDATE jobs SET type='retired' WHERE id=?", [job.id]);
    db.run("UPDATE operations SET kind='retired', id=? WHERE id=?", [retired,original]);
    db.run("UPDATE job_executions SET run_id=? WHERE job_id=?", [retired,job.id]);
  })();
  expect(() => new BooksRepo(db)).toThrow("Unconverted");
  db.run("UPDATE operations SET status='done' WHERE id=?", [retired]);
  expect(new BooksRepo(db).getJobStatus(job.id)).toBe("succeeded");
  db.run("UPDATE operations SET input_json=json_set(input_json,'$.jobId',-1) WHERE id=?", [retired]);
  expect(() => new BooksRepo(db)).toThrow("Unconverted");
});

test.each(["unknown", "renamed", "wrong-input", "wrong-stage"])(
  "refuses to strand a standalone %s operation after conversion", fault => {
    using db = new Database(":memory:");
    const { repo } = setup(db);
    const id = scheduleBookCopies(repo, { id: 1, book_id: 2, media_type: "audio" });
    expect(() => new BooksRepo(db)).not.toThrow();
    if (fault === "unknown") repo.operations.enqueue("future", "unknown", "scan", {});
    if (fault === "renamed") db.exec("UPDATE operations SET id='dispatch-selected-copies:' || lower(hex(randomblob(32)))");
    if (fault === "wrong-input") db.exec("UPDATE operations SET input_json=json_set(input_json,'$.acquisitionId',20)");
    if (fault === "wrong-stage") db.exec("UPDATE operations SET stage='scan'");
    expect(() => new BooksRepo(db)).toThrow("Unconverted");
    if (fault !== "renamed") expect(repo.operations.get(id)?.status).toBe("ready");
  });

test("a real operation persists only the safe cause and reports the same outcome across surfaces", async () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  const job = repo.createJob({ type: "metadata_hydration", maxAttempts: 2 });
  for (const terminal of [false, true]) {
    const claim = claimJob(repo, "metadata_hydration")!;
    await expect(runJobOperation(repo, claim, "metadata_hydration-failed", async () => {
      throw new Error("HTTP 429 https://fixture.invalid/?key=private");
    })).rejects.toThrow("HTTP 429");
    const row = repo.getJob(job.id)!;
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
  expect(jobOutcome({ ...evidence, status: "failed" }, 10, true)).toEqual({
    error: null, nextWakeAt: null, recovery: "queued", status: "queued",
  });
  expect(bookOutcome({ type: "acquire", status: "queued", error: null, next_run_at: evidence.next_run_at }, true, 10).state).toBe("waiting_provider");
});

test("a job cannot save a resume step belonging to another machine", () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  repo.createJob({ type: "metadata_hydration" });
  const claim = claimJob(repo, "metadata_hydration")!;
  const ops = repo.operations;
  expect(() => ops.checkpoint(claim, {}, "inspect")).toThrow("stage");
  expect(() => ops.advance(claim, () => ({ to: "ready", stage: "inspect" }))).toThrow("stage");
  expect(ops.get(claim.id)).toEqual(claim);
});

test("ownership loss aborts cooperative I/O without retrying a cancelled job", async () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  const job = repo.createJob({ type: "metadata_hydration" });
  const claim = claimJob(repo, "metadata_hydration", 300)!;
  let aborted = false;
  const result = runJobOperation(repo, claim, "unexpected", async () => {
    const signal = currentEffects()!.signal;
    repo.markJobCancelled(job.id);
    await Promise.race([new Promise<void>(resolve => signal.addEventListener("abort", () => {
      aborted = true;
      resolve();
    }, { once: true })), Bun.sleep(1000)]);
    return { to: "done" };
  });
  await expect(result).rejects.toThrow("exclusive ownership");
  expect(aborted).toBe(true);
  expect(repo.operations.get(claim.id)).toMatchObject({ status: "cancelled", failures: 0 });
});

test("a scheduled start survives reopen, duplicate enqueue and unrelated wakes", async () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  const nextRunAt = new Date(Date.now() + 60_000).toISOString();
  const request = { type: "metadata_hydration", idempotencyKey: "scheduled" } as const;
  const job = repo.createJob({ ...request, nextRunAt });
  expect(job.next_run_at).toBe(nextRunAt);
  const reopened = new BooksRepo(db);
  const tick = operationDispatcher({ repo: reopened, getSettings: () => reopened.getSettings() });
  expect(reopened.createJob(request).id).toBe(job.id);
  const id = reopened.getJobExecution(job.id)!.run_id;
  reopened.operations.wake(id);
  expect(await tick()).toBe(false);
  expect(reopened.getJob(job.id)?.next_run_at).toBe(nextRunAt);
  db.query("UPDATE operations SET due_ms=? WHERE id=?").run(Date.now(), id);
  expect(await tick()).toBe(true);
  expect(reopened.getJobStatus(job.id)).toBe("succeeded");
  expect(reopened.listExecutionJobs().every(job => reopened.getJobExecution(job.id) !== null)).toBe(true);
  expect(() => reopened.createJob({ type: "metadata_hydration", nextRunAt: "never" })).toThrow("schedule");
  expect(db.query("SELECT id FROM jobs").all()).toEqual([{ id: job.id }]);
});
