import type { output } from "zod";
import type { backfillSummarySchema, TargetProgress } from "../media/backfill-progress";
import type { CrossSeedCommand, CrossSeedReceipt } from "../media/cross-seed-state";

type Summary = output<typeof backfillSummarySchema>;
type Start = { requestId: string; limitPerProvider: number };
type Page = { requestId: string; offset: number; limit: number };
type Progress = Summary & { targets: TargetProgress[]; nextOffset: number | null };
type Report = { reportId: string; sourceTorrentId: number; reason: string };
type Receipt = Pick<CrossSeedReceipt, "command" | "commandHash" | "jobId" | "createdAt" | "origin" | "outcome">;

export function startBackfill(d: { start(input: Start): Summary }, input: Start) {
  return d.start(input);
}

export function backfillStatus(d: { progress(page: Page): Progress }, page: Page) {
  return d.progress(page);
}

export function latestBackfill(d: { latest(): Summary | null }) {
  return { backfill: d.latest() };
}

export function cancelBackfill(d: { cancel(requestId: string): Summary }, { requestId }: { requestId: string }) {
  return d.cancel(requestId);
}

export function reportNuked(d: { confirmAndReplace(report: Report): void }, report: Report) {
  d.confirmAndReplace(report);
}

type Estimate = {
  candidateHash?: string; status: string; likelyReuseBytes: number; totalBytes: number;
  reasons: string[]; verification: string;
};

export async function previewCrossSeed(d: {
  loadCandidate(command: CrossSeedCommand): Promise<{ estimate(): Promise<Estimate> }>;
}, command: CrossSeedCommand) {
  const candidate = await d.loadCandidate(command);
  return candidate.estimate();
}

export function createCrossSeed(d: { queue(command: CrossSeedCommand): Receipt }, command: CrossSeedCommand) {
  return d.queue(command);
}

export function crossSeedStatus(d: { selected(): Receipt | null } | { recent(): Receipt[] }) {
  if ("recent" in d) return { operations: d.recent() };
  const operation = d.selected();
  return { operations: operation ? [operation] : [] };
}
