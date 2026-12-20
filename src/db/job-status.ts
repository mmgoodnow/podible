import type { JobRow, JobStatus } from "../app-types";
import type { ReuseFailure } from "@podible/application/reuse-failure";

export type JobLifecycle = Pick<JobRow, "status" | "error" | "attempt_count" | "next_run_at" | "updated_at">;
export type JobWait = { reason: "provider-search"; media: "audio" | "ebook" };
export type JobReader = {
  read(runIds: string[]): Map<string, JobLifecycle>;
  readStatus?(runId: string): JobStatus | null;
  readStatuses?(runIds: string[]): Map<string, JobStatus>;
  assertLinks?(domainFilename: string): void;
  waits?(runIds: string[]): Map<string, JobWait[]>;
  activityJobIds?(domainFilename: string): number[];
  activityReuseFailure?(runId: string): ReuseFailure | null;
};
