import { bookOutcome, failureMessage, jobOutcome } from "../../src/job-outcome";
import { currentEffects } from "../../src/runtime/execution-effects";
import { runJobOperation } from "../../src/worker/job-operation";
import { agentUsagePrometheus, recordAgentUsage } from "../../src/agent-usage";
import { scheduleBookCopies } from "../../src/media/reuse-dispatch";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration, runMigrations } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { claimJob } from "../../src/worker/operation-admission";

function setup(db: Database) {
  runMigrations(db);
  finalizeJobJournalMigration(db);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  const ctx = { repo, getSettings: () => repo.getSettings() };
  return { repo, ctx };
}

test("neither an old handle nor the converted repository can reassign a journal owner", () => {
  using db = new Database(":memory:");
  const { repo: old } = setup(db);
  db.exec("CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY); INSERT INTO operation_cutover VALUES (1)");
  const current = new BooksRepo(db);
  const job = current.createJob({ type: "metadata_hydration" });
  const link = current.getJobExecution(job.id)!;
  for (const repo of [old, current]) {
    expect(() => repo.ownJobExecution(job.id, link.run_id, "legacy")).toThrow("after cutover");
    expect(() => repo.attachJobExecution(job.id, "legacy")).toThrow("after cutover");
    expect(() => repo.acknowledgeJobCommand(1)).toThrow("after cutover");
    expect(() => repo.finishJobJournalMigration()).toThrow("after cutover");
  }
  expect(() => old.createJob({ type: "metadata_hydration" })).toThrow("after cutover");
  expect(current.listJobCommands()).toEqual([]);
  expect(current.getJobExecution(job.id)).toEqual({ ...link, owner_token: null });
  expect(new BooksRepo(db).listActivityJobs().map(row => row.id)).toEqual([job.id]);
});

test.each(["foreign", "owner", "command", "orphan", "generation", "input", "extended", "boolean", "stage"])(
  "refuses application dispatch with %s work before claiming any jobs", fault => {
    using db = new Database(":memory:");
    const { repo } = setup(db);
    repo.useOperationJobs();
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
    const fresh = new BooksRepo(db);
    expect(() => operationDispatcher({ repo: fresh, getSettings: () => fresh.getSettings() })).toThrow("Unconverted");
    expect(repo.operations.get(id)?.status).toBe("ready");
  });

test("maintenance waits for jobs without named resources too", () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  repo.useOperationJobs();
  const job = repo.createJob({ type: "metadata_hydration" });
  expect(claimJob(repo, "metadata_hydration")).not.toBeNull();
  repo.createJob({ type: "tv_reconcile" });
  expect(claimJob(repo, "tv_reconcile")).toBeNull();
  repo.markJobCancelled(job.id);
  expect(claimJob(repo, "tv_reconcile")).not.toBeNull();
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
  expect(repo.listJobCommands()).toEqual([]);
  expect(await tick()).toBe(false);
});

test("pressure and stewardship finish on an isolated worker with no configured client", async () => {
  using db = new Database(":memory:");
  const { repo, ctx } = setup(db);
  const tick = operationDispatcher({ ...ctx, onLog() {}, stewardshipAdapters: { connection: null, retirement: { daemon: null } } });
  for (const type of ["tv_retention_pressure", "torrent_stewardship_collect"] as const) {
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

test.each(["unknown", "renamed", "wrong-input", "wrong-stage"])(
  "refuses to strand a standalone %s operation after conversion", fault => {
    using db = new Database(":memory:");
    const { repo } = setup(db);
    const id = scheduleBookCopies(repo, { id: 1, book_id: 2, media_type: "audio" });
    expect(() => new BooksRepo(db).useOperationJobs()).not.toThrow();
    if (fault === "unknown") repo.operations.enqueue("future", "unknown", "scan", {});
    if (fault === "renamed") db.exec("UPDATE operations SET id='dispatch-selected-copies:' || lower(hex(randomblob(32)))");
    if (fault === "wrong-input") db.exec("UPDATE operations SET input_json=json_set(input_json,'$.acquisitionId',20)");
    if (fault === "wrong-stage") db.exec("UPDATE operations SET stage='scan'");
    expect(() => new BooksRepo(db).useOperationJobs()).toThrow("Unconverted");
    if (fault !== "renamed") expect(repo.operations.get(id)?.status).toBe("ready");
  });

test("a real operation persists only the safe cause and reports the same outcome across surfaces", async () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  repo.useOperationJobs();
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
  repo.useOperationJobs();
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
  repo.useOperationJobs();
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
  repo.useOperationJobs();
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
  expect(reopened.listJobCommands()).toEqual([]);
  expect(() => reopened.createJob({ type: "metadata_hydration", nextRunAt: "never" })).toThrow("schedule");
  expect(db.query("SELECT id FROM jobs").all()).toEqual([{ id: job.id }]);
});
