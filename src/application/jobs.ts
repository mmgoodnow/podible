import type { JobStatus } from "../app-types";
import { READABLE_JOB_TYPES, type ReadableJobType } from "../job-types";
import { ApplicationError } from "./error";

type Job = { id: number; title: (() => string | null) | null };
type Selection = { jobId: number };

function enrichJob({ id, title }: Job) {
  return title ? { id, book_title: title() } : { id };
}

export function listJobs(d: { byType(type: ReadableJobType): Job[] }, { type, limit }: { type?: ReadableJobType; limit?: number }) {
  const jobs = type ? d.byType(type) : READABLE_JOB_TYPES.flatMap(kind => d.byType(kind));
  return jobs.sort((a, b) => b.id - a.id).slice(0, limit ?? 50).map(enrichJob);
}

function missing(jobId: number) {
  return new ApplicationError(-32000, "Job not found", { error: "not_found", jobId });
}

export function getJob(d: { selected(): Job | null }, { jobId }: Selection) {
  const job = d.selected();
  if (!job) throw missing(jobId);
  return enrichJob(job);
}

export function retryJob(d: { status(): JobStatus | null; retry(): void }, { jobId }: Selection) {
  const status = d.status();
  if (!status) throw missing(jobId);
  if (status !== "failed" && status !== "cancelled") {
    throw new ApplicationError(-32000, "Job is not retryable", { error: "not_retryable", jobId, status });
  }
  d.retry();
}
