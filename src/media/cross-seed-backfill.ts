import type { JobStatus } from "../app-types";
import type { SyncTransactionCallback } from "../db-transaction";
import { z } from "zod";
import type { IndexerGateway, IndexerMedia } from "./indexer-gateway";
import type { DiscoveredIndexer } from "./prowlarr";
import { backfillSummarySchema, count, key, latestKey, targetKey, targetSchema, type TargetProgress } from "./backfill-progress";
export { backfillSummarySchema } from "./backfill-progress";

export const backfillStartSchema = z.object({ requestId: z.string().uuid(), limitPerProvider: z.number().int().min(1).max(150).default(50) }).strict();
export const backfillStatusParamsSchema = z.object({ requestId: z.string().uuid(), offset: count.default(0), limit: z.number().int().min(1).max(100).default(25) }).strict();
export const backfillStatusSchema = backfillSummarySchema.extend({ targets: z.array(targetSchema), nextOffset: count.nullable() });
type Summary = z.infer<typeof backfillSummarySchema>;
export type CrossSeedBackfillAdapters = {
  sources?: (media: IndexerMedia) => Promise<DiscoveredIndexer[]>;
  gateway?: Pick<IndexerGateway, "search">;
};

type BackfillStatus = {
  getJsonState<T>(key: string): T | null;
  getJobStatus(id: number): JobStatus | null;
};
type BackfillChange = {
  transaction<T>(fn: SyncTransactionCallback<T>): T;
  setJsonState(key: string, value: unknown): void;
};

export function startCrossSeedBackfill(repo: BackfillChange & BackfillStatus & {
  createJob(input: { type: "torrent_reuse_backfill"; payload: { requestId: string }; idempotencyKey: string }): { id: number };
}, raw: z.input<typeof backfillStartSchema>): Summary {
  const input = backfillStartSchema.parse(raw);
  return repo.transaction(() => {
    const prior = repo.getJsonState<Summary>(key(input.requestId));
    if (prior) {
      if (prior.limitPerProvider !== input.limitPerProvider) throw new Error("Backfill request ID already has different parameters");
      return backfillSummarySchema.parse(prior);
    }
    const latest = latestCrossSeedBackfill(repo).backfill;
    if (latest && ["queued", "running"].includes(repo.getJobStatus(latest.jobId) ?? "")) return latest;
    const job = repo.createJob({ type: "torrent_reuse_backfill", payload: { requestId: input.requestId }, idempotencyKey: key(input.requestId) });
    const now = new Date().toISOString();
    const state: Summary = { ...input, jobId: job.id, status: "queued", scanned: 0, total: 0, queued: 0, skipped: 0, errors: 0, createdAt: now, updatedAt: now };
    repo.setJsonState(key(input.requestId), state);
    repo.setJsonState(latestKey, input.requestId);
    return state;
  });
}

export function latestCrossSeedBackfill(repo: BackfillStatus): { backfill: Summary | null } {
  const id = repo.getJsonState<string>(latestKey);
  if (!id) return { backfill: null };
  return { backfill: backfillSummarySchema.parse(crossSeedBackfillStatus(repo, { requestId: id, limit: 1 })) };
}

export function cancelCrossSeedBackfill(repo: BackfillChange & BackfillStatus & {
  markJobCancelled(id: number, message: string): void;
}, id: string): Summary {
  return repo.transaction(() => {
    const state = backfillSummarySchema.parse(repo.getJsonState(key(id)));
    repo.markJobCancelled(state.jobId, "Administrator cancelled cross-seed backfill");
    const status = repo.getJobStatus(state.jobId);
    if (status !== "succeeded" && status !== "failed") state.status = "cancelled";
    state.updatedAt = new Date().toISOString(); repo.setJsonState(key(id), state); return state;
  });
}

export function crossSeedBackfillStatus(repo: BackfillStatus, raw: z.input<typeof backfillStatusParamsSchema>) {
  const input = backfillStatusParamsSchema.parse(raw), stored = repo.getJsonState<Summary>(key(input.requestId));
  if (!stored) throw new Error("Unknown cross-seed backfill");
  const state = backfillSummarySchema.parse(stored), jobStatus = repo.getJobStatus(state.jobId);
  if (jobStatus === "cancelled" || jobStatus === "failed") state.status = jobStatus;
  else if ((jobStatus === "queued" || jobStatus === "running") && ["failed", "cancelled", "queued"].includes(state.status)) state.status = jobStatus;
  const targets: TargetProgress[] = [];
  for (let index = input.offset; index < Math.min(state.total, input.offset + input.limit); index++) {
    const progress = repo.getJsonState<TargetProgress>(targetKey(input.requestId, index));
    if (progress) targets.push(targetSchema.parse(progress));
  }
  return { ...state, targets, nextOffset: input.offset + input.limit < state.total ? input.offset + input.limit : null };
}
