import { randomUUID } from "node:crypto";
import type { z } from "zod";
import type { shadowCaseSchema, shadowReviewSchema } from "../movies/shadow-types";
import type { TvShadowCase } from "../tv/shadow-types";
import { ApplicationError } from "./error";

type MovieCase = z.infer<typeof shadowCaseSchema>;
type Review = Pick<z.infer<typeof shadowReviewSchema>, "verdict" | "notes">;
type Page = { cursor?: number; limit: number; includeHistory: boolean };
type Read<T> = { readCase(id: number): T | null };
type Sync = { enqueueSync(key: string): number };

export function shadowStatus<T>(d: {
  configuration(): T;
  latestSync(): { jobId: number; status: string; error: string | null; createdAt: string } | null;
}) {
  return { ...d.configuration(), lastSync: d.latestSync() };
}

export function listCases<T extends { id: number }>(d: { cases(page: Page): T[] }, page: Page) {
  const items = d.cases(page);
  return { items, nextCursor: items.length === page.limit ? items.at(-1)!.id : null };
}

function lookup<T>(message: string) {
  return (d: Read<T>, { caseId }: { caseId: number }) => {
    const row = d.readCase(caseId);
    if (!row) throw new ApplicationError(-32602, message);
    return { case: row };
  };
}
export const getMovieShadowCase = lookup<MovieCase>("Shadow case not found");
export const getTvShadowCase = lookup<TvShadowCase>("TV audit case not found");

export function syncMovieShadow(d: Sync & { enabled(): boolean }) {
  if (!d.enabled()) throw new ApplicationError(-32602, "Shadow mode is disabled");
  return { jobId: d.enqueueSync(`shadow-manual:${randomUUID()}`) };
}

export function syncTvShadow(d: Sync & { sonarrConfigured(): boolean }) {
  if (!d.sonarrConfigured()) throw new ApplicationError(-32602, "Configure the server Sonarr connection first");
  return { jobId: d.enqueueSync(`tv-shadow-manual:${randomUUID()}`) };
}

type Execution = { status: string; retry(): number };
function retry<T extends Execution>(message: string, finished: (execution: T) => boolean) {
  return (d: { caseExecution(): T | null }) => {
    const execution = d.caseExecution();
    if (!execution || finished(execution) || !["failed", "cancelled"].includes(execution.status))
      throw new ApplicationError(-32602, message);
    return { jobId: execution.retry() };
  };
}
export const retryMovieShadow = retry("Case has no failed execution to retry", () => false);
export const retryTvShadow = retry("Case has no failed unfinished evaluation to retry", (e: Execution & { finished: boolean }) => e.finished);

export function reviewMovieShadow(d: Read<MovieCase> & {
  recordReview(review: Review & { reviewedAt: string }): void;
}, { caseId, verdict, notes }: Review & { caseId: number }) {
  getMovieShadowCase(d, { caseId });
  d.recordReview({ verdict, notes, reviewedAt: new Date().toISOString() });
  return getMovieShadowCase(d, { caseId });
}
