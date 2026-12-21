import { admitPeriodic, periodicPrefix } from "../application/periodic";
import type { CreateJobInput, JobStore } from "../db/job-store";

export { periodicPrefix };

type Queue = Pick<JobStore, "transaction" | "latestJobByDedupePrefix" | "createJob">;

export function queuePeriodicJob(repo: Queue, input: CreateJobInput) {
  const job = { type: input.type, dedupe_key: input.idempotencyKey,
    payload_json: input.payload === undefined ? null : JSON.stringify(input.payload), book_id: input.bookId ?? null, release_id: input.releaseId ?? null };
  return repo.transaction(() => admitPeriodic(job, prefix => repo.latestJobByDedupePrefix(input.type, prefix), () => repo.createJob(input)));
}
