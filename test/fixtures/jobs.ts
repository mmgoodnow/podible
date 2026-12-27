import type { Receipt } from "@podible/lifecycle/store";
import type { TestStores } from "./stores";
import type { Database } from "bun:sqlite";
import type { JobLifecycle } from "../../src/db/job-status";
import type { LibraryStore } from "../../src/db/library-store";

/** Resolve an admission receipt for tests that inspect the persisted TV attempt. */
export function storedTvAttempt({ tv }: Pick<TestStores, "tv">, { acquisition, shared }: Receipt["all"][number]) {
  const { id, key } = acquisition;
  if (key === undefined || id !== "tv:" + key) throw Error("Expected a TV admission");
  const row = tv.acquisition(key);
  if (!row) throw Error("Missing admitted TV acquisition");
  return { acquisition: row, shared };
}

export function setJob(repo: LibraryStore, id: number, state: Partial<JobLifecycle>) {
  const row = { ...repo.getJob(id)!, ...state };
  const status = row.status === "succeeded" ? "done" : row.status === "queued" ? "ready" : row.status;
  const now = Date.parse(row.updated_at);
  repo["db"].query("UPDATE operations SET status=?,lease=?,due_ms=?,updated_ms=?,failure=?,failures=? WHERE id=?")
    .run(status, status === "running" ? "fixture" : null, row.next_run_at ? Date.parse(row.next_run_at) : now, now,
      row.error, Math.max(0,row.attempt_count - Number(["running","done"].includes(status))), repo.getJobExecution(id)!.run_id);
  return repo.getJob(id)!;
}

export function seedJob(repo: LibraryStore, { status, ...input }: Parameters<LibraryStore["schedule"]>[0] & { status?: JobLifecycle["status"] }) {
  const job = repo.schedule(input);
  return status ? setJob(repo, job.id, { status }) : job;
}

/** Adjust only historical execution state or retry budget after normal admission. */
export function admittedJob<T extends { acquisition: { job_id: number | null }; shared: boolean }>(
  repo: LibraryStore, result: T, { maxAttempts, ...state }: Partial<JobLifecycle> & { maxAttempts?: number },
): T {
  const id = result.acquisition.job_id;
  if (result.shared || !id) throw Error("Expected a newly admitted job");
  if (maxAttempts !== undefined) repo["db"].run("UPDATE operations SET max_attempts=? WHERE receipt=?", [maxAttempts,id]);
  if (Object.keys(state).length) setJob(repo,id,state);
  return result;
}

// Old databases can contain an independently queued duplicate movie job or a
// publisher created after staging. Neither is a valid new admission.
export function historicalWriter(db: Database, source:
  | { type: "movie_acquire"; acquisitionId: number }
  | { type: "item_lifecycle"; acquisitionId: string; workId: string }) {
  const payload = source.type === "movie_acquire" ? { acquisitionId: source.acquisitionId }
    : { v: 1, id: source.acquisitionId, action: "initial", workId: source.workId };
  const now = Date.now();
  const row = db.run("INSERT INTO jobs(type,payload_json,created_at,acquisition_id) VALUES(?,?,?,?)",
    [source.type, JSON.stringify(payload), new Date(now).toISOString(), source.type === "item_lifecycle" ? source.acquisitionId : null]);
  const jobId = Number(row.lastInsertRowid);
  const run = `job:${source.type}:${jobId}:0`;
  db.run(`INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms) VALUES(?,?,?,?,'ready',?,?)`,
    [run,source.type,source.type === "movie_acquire" ? "acquire" : "discover",
      JSON.stringify({v:1,jobId,generation:0}), now, now]);
  db.run("INSERT INTO job_executions(job_id,run_id) VALUES(?,?)", [jobId,run]);
  return jobId;
}
