import type { JobLifecycle } from "../../src/db/job-status";
import type { JobStore } from "../../src/db/job-store";

export function setJob(repo: JobStore, id: number, state: Partial<JobLifecycle>) {
  const row = { ...repo.getJob(id)!, ...state };
  const status = row.status === "succeeded" ? "done" : row.status === "queued" ? "ready" : row.status;
  const now = Date.parse(row.updated_at);
  repo["db"].query("UPDATE operations SET status=?,lease=?,due_ms=?,updated_ms=?,failure=?,failures=? WHERE id=?")
    .run(status, status === "running" ? "fixture" : null, row.next_run_at ? Date.parse(row.next_run_at) : now, now,
      row.error, Math.max(0,row.attempt_count - Number(["running","done"].includes(status))), repo.getJobExecution(id)!.run_id);
  return repo.getJob(id)!;
}

export function seedJob(repo: JobStore, { status, ...input }: Parameters<JobStore["createJob"]>[0]) {
  const job = repo.createJob(input);
  return status ? setJob(repo, job.id, { status }) : job;
}
