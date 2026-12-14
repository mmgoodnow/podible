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

test.each(["foreign", "owner", "command", "orphan", "generation", "input"])(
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
