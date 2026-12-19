import { mediaJobs } from "./media-adapters";
import { processCoverGenerationJob } from "../library/cover-generation";
import { processScreenIssueDiagnosisJob } from "../issues/diagnosis-job";
import type { JobRow, JobType } from "../app-types";
import { isOperationJob, isMachineJob, type MachineJob } from "../job-types";

import type { WorkerContext } from "./context";
import { processFullLibraryRefreshJob, processReconcileJob } from "./maintenance";
import { processMetadataHydrationJob } from "./metadata-hydration";
import { reconcileMovies } from "../movies/maintenance";
import { syncMovieShadow, evaluateMovieShadow } from "../movies/shadow";
import { syncSeerrRequests } from "../movies/dual-write";
import { syncIndexerFeeds } from "./indexer-feeds";
import { syncTvShadow, evaluateTvShadow } from "../tv/shadow";
import { syncTvRequests } from "../tv/sync";
import { reconcileTv } from "../tv/maintenance";
import { runRetentionCleanup } from "../media/retention-execution";
import { processStewardshipCollection } from "../media/torrent-stewardship-worker";
import { discoverCrossSeeds } from "../media/cross-seed-feed";
import { collectTransferMetrics } from "../media/transfer-metrics-collect";

export type JobProcessResult = "done";

type Handler = (ctx: WorkerContext, job: JobRow) => Promise<JobProcessResult>;
// Durable machines need a claim. Do not require a second, lease-free
// implementation merely to satisfy the one-step dispatcher.
export const handlers: Record<Exclude<JobType,MachineJob>, Handler> = {
  ...mediaJobs,
  screen_issue_diagnosis: processScreenIssueDiagnosisJob,
  async torrent_metrics_collect(ctx) {
    await collectTransferMetrics(ctx.repo, { ...ctx.transferMetricsAdapters, assertActive: ctx.assertOperationActive });
    return "done";
  },
  torrent_reuse_feed: discoverCrossSeeds,
  torrent_stewardship_collect: (ctx, job) => processStewardshipCollection(ctx, job, ctx.stewardshipAdapters),
  retention_cleanup: (ctx, job) => runRetentionCleanup(ctx, job, ctx.retentionAdapters),
  tv_sync: syncTvRequests,
  tv_reconcile: ctx => reconcileTv(ctx),
  tv_shadow_sync: ctx => syncTvShadow(ctx),
  tv_shadow_evaluate: evaluateTvShadow,
  indexer_feed_sync: ctx => syncIndexerFeeds(ctx),
  movie_dual_write_sync: syncSeerrRequests,
  movie_shadow_sync: ctx => syncMovieShadow(ctx),
  movie_shadow_evaluate: evaluateMovieShadow,
  movie_reconcile: ctx => reconcileMovies(ctx),
  reconcile: processReconcileJob,
  full_library_refresh: processFullLibraryRefreshJob,
  cover_generation: processCoverGenerationJob,
  metadata_hydration: processMetadataHydrationJob,
};

export async function processJob(ctx: WorkerContext, job: JobRow): Promise<JobProcessResult> {
  if (!isOperationJob(job.type)) throw Error("Retired operation");
  if (isMachineJob(job.type)) throw new Error("Durable jobs require an operation claim");
  const handler = Object.hasOwn(handlers, job.type) && handlers[job.type];
  if (!handler) throw new Error(`Unsupported job type: ${job.type}`);
  return handler(ctx, job);
}
