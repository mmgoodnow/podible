import type { z } from "zod";
import type { shadowCaseSchema, shadowReviewSchema } from "../movies/shadow-types";
import { randomUUID } from "node:crypto";
import { ApplicationError } from "./error";

type MovieShadowCase = z.infer<typeof shadowCaseSchema>;
type Review = Pick<z.infer<typeof shadowReviewSchema>, "verdict" | "notes">;
type Page = { cursor?: number; limit: number; includeHistory: boolean };
type Settings = {
  enabled: boolean; radarrUrl: string; keyConfigured: boolean;
  pathMappings: { remoteRoot: string; localRoot: string }[];
  pollIntervalMinutes: number; lookbackDays: number; maxCasesPerSync: number;
};

export function movieShadowStatus(d: {
  configuration(): Settings;
  latestSync(): { jobId: number; status: string; error: string | null; createdAt: string } | null;
}) {
  return { ...d.configuration(), lastSync: d.latestSync() };
}

export function listMovieShadowCases(d: { cases(page: Page): MovieShadowCase[] }, page: Page) {
  const items = d.cases(page);
  return { items, nextCursor: items.length === page.limit ? items.at(-1)!.id : null };
}

export function getMovieShadowCase(d: { readCase(id: number): MovieShadowCase | null }, { caseId }: { caseId: number }) {
  const row = d.readCase(caseId);
  if (!row) throw new ApplicationError(-32602, "Shadow case not found");
  return { case: row };
}

export function syncMovieShadow(d: { enabled(): boolean; enqueueSync(key: string): number }) {
  if (!d.enabled()) throw new ApplicationError(-32602, "Shadow mode is disabled");
  return { jobId: d.enqueueSync(`shadow-manual:${randomUUID()}`) };
}

export function retryMovieShadow(d: {
  caseExecution(): { status: string; retry(): number } | null;
}) {
  const execution = d.caseExecution();
  if (!execution || !["failed", "cancelled"].includes(execution.status))
    throw new ApplicationError(-32602, "Case has no failed execution to retry");
  return { jobId: execution.retry() };
}

export function reviewMovieShadow(d: {
  readCase(id: number): MovieShadowCase | null;
  recordReview(review: Review & { reviewedAt: string }): void;
}, { caseId, verdict, notes }: Review & { caseId: number }) {
  if (!d.readCase(caseId)) throw new ApplicationError(-32602, "Shadow case not found");
  d.recordReview({ verdict, notes, reviewedAt: new Date().toISOString() });
  return { case: d.readCase(caseId)! };
}
