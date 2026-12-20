import type { Access } from "../runtime/store-ports";
import { isOperationJob, jobPolicy } from "../job-types";
import type { JobRow } from "../app-types";

export function periodicPrefix(job: Pick<JobRow, "type" | "payload_json" | "book_id" | "release_id"> & { dedupe_key?: string | null }): string | null {
  if (!isOperationJob(job.type)) return null;
  const prefix = jobPolicy[job.type]?.periodic?.find(value => job.dedupe_key?.startsWith(value));
  return prefix && !job.book_id && !job.release_id &&
    (job.payload_json === null || job.payload_json === "{}") ? prefix : null;
}

/** Polling is a latest-state observation, not one obligation per missed wall-clock interval. */
export function queuePeriodicJob(repo: Access<"latestJobByDedupePrefix" | "createJob">, input: Parameters<Access<"createJob">["createJob"]>[0]) {
  const prefix = periodicPrefix({ type: input.type, dedupe_key: input.idempotencyKey ?? null,
    payload_json: input.payload === undefined ? null : JSON.stringify(input.payload), book_id: input.bookId ?? null, release_id: input.releaseId ?? null });
  const previous = prefix ? repo.latestJobByDedupePrefix(input.type, prefix) : null;
  return previous && ["queued", "running"].includes(previous.status) ? previous : repo.createJob(input);
}
