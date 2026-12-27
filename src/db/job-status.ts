import type { JobRow } from "../app-types";

export type JobLifecycle = Pick<JobRow, "status" | "error" | "attempt_count" | "next_run_at" | "updated_at">;
export type JobWait = { reason: "provider-search"; media: "audio" | "ebook" };
