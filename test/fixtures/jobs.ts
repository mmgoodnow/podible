import type { JobLifecycle } from "../../src/db/job-status";
import type { JobStore } from "../../src/db/job-store";
import type { Database } from "bun:sqlite";

// Older workers serialized their destinations into the command itself.
export function legacyWriterCommands(db:Database) {
  db.exec(`UPDATE jobs AS j SET payload_json=json_patch(coalesce(j.payload_json,'{}'),json_object(
    'manifestationId',m.id,'sequenceInManifestation',d.position,
    'audioEditionRequestId',CASE WHEN d.purpose='specific' THEN d.requested_by END,
    'repairReviewJobId',CASE WHEN d.purpose='repair' THEN d.requested_by END))
    FROM lifecycle_writer_destinations d JOIN manifestation_keys m ON m.version_id=d.version_id
    WHERE d.job_id=j.id`);
}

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
