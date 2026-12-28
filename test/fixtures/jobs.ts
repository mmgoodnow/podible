import type { Receipt } from "@podible/lifecycle/store";
import type { TestStores } from "./stores";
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

/** Resolve the direct operation, including when a movie and TV attempt have the same numeric key. */
export function admittedJob<T extends { acquisition: { id: number }; shared: boolean }>(
  repo: LibraryStore, result: T, { maxAttempts, ...state }: Partial<JobLifecycle> & { maxAttempts?: number },
): T {
  if (result.shared) throw Error("Expected a newly admitted acquisition");
  const family = "request_id" in result.acquisition ? "tv" : "movie";
  const receipt = repo.acquisitionReceipt(family + ":" + result.acquisition.id);
  if (maxAttempts !== undefined) repo["db"].run("UPDATE operations SET max_attempts=? WHERE receipt=?", [maxAttempts,receipt]);
  if (Object.keys(state).length) setJob(repo,receipt,state);
  return result;
}
