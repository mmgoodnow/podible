import type { TvShadowCase } from "../tv/shadow-types";
import { randomUUID } from "node:crypto";
import { ApplicationError } from "./error";

type Page = { cursor?: number; limit: number; includeHistory: boolean };
type Settings = {
  sonarrConfigured: boolean; agentConfigured: boolean; pathMappingCount: number;
  pollIntervalMinutes: number; lookbackDays: number; maxCasesPerSync: number;
};

export function tvShadowStatus(d: {
  configuration(): Settings;
  latestSync(): { jobId: number; status: string; error: string | null; createdAt: string } | null;
}) {
  return { ...d.configuration(), lastSync: d.latestSync() };
}

export function listTvShadowCases(d: { cases(page: Page): TvShadowCase[] }, page: Page) {
  const items = d.cases(page);
  return { items, nextCursor: items.length === page.limit ? items.at(-1)!.id : null };
}

export function getTvShadowCase(d: { readCase(id: number): TvShadowCase | null }, { caseId }: { caseId: number }) {
  const row = d.readCase(caseId);
  if (!row) throw new ApplicationError(-32602, "TV audit case not found");
  return { case: row };
}

export function syncTvShadow(d: { sonarrConfigured(): boolean; enqueueSync(key: string): number }) {
  if (!d.sonarrConfigured()) throw new ApplicationError(-32602, "Configure the server Sonarr connection first");
  return { jobId: d.enqueueSync(`tv-shadow-manual:${randomUUID()}`) };
}

export function retryTvShadow(d: {
  caseExecution(): { status: string; finished: boolean; retry(): number } | null;
}) {
  const execution = d.caseExecution();
  if (!execution || execution.finished || !["failed", "cancelled"].includes(execution.status))
    throw new ApplicationError(-32602, "Case has no failed unfinished evaluation to retry");
  return { jobId: execution.retry() };
}
