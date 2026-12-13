import { isMediaJob, mediaJobs } from "./media-adapters";
import { processChapterAnalysisJob } from "../library/chapter-analysis";
import { processCoverGenerationJob } from "../library/cover-generation";
import { processScreenIssueDiagnosisJob } from "../issues/diagnosis-job";
import type { JobRow } from "../app-types";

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
import { runTvRetentionCleanup } from "../media/tv-retention-execution";
import { runTvRetentionPressure } from "../media/tv-retention-pressure";
import { processCrossSeed } from "../media/cross-seed";
import { discoverCrossSeeds } from "../media/cross-seed-feed";
import { processCrossSeedBackfill } from "../media/cross-seed-backfill";
import { processTransferMetrics } from "../media/transfer-metrics-collect";

export type JobProcessResult = "done";

/** Domain handlers are code, not a database execution-type enum. */
export async function processJob(ctx: WorkerContext, job: JobRow): Promise<JobProcessResult> {
  if (isMediaJob(job.type)) return mediaJobs[job.type](ctx, job);
  if (job.type === "screen_issue_diagnosis") return processScreenIssueDiagnosisJob(ctx, job);
  if (job.type === "torrent_metrics_collect") return processTransferMetrics(ctx, job);
  if (job.type === "torrent_reuse") return processCrossSeed(ctx, job);
  if (job.type === "torrent_reuse_feed") return discoverCrossSeeds(ctx, job);
  if (job.type === "torrent_reuse_backfill") return processCrossSeedBackfill(ctx, job);
  if (job.type === "tv_retention_cleanup") return runTvRetentionCleanup(ctx, job, ctx.tvRetentionAdapters);
  if (job.type === "tv_retention_pressure") return runTvRetentionPressure(ctx, job, ctx.tvRetentionAdapters);
  if (job.type === "torrent_stewardship_collect") return processStewardshipCollection(ctx, job, ctx.stewardshipAdapters);
  if (job.type === "retention_cleanup") return runRetentionCleanup(ctx, job, ctx.retentionAdapters);
  if (job.type === "tv_sync") return syncTvRequests(ctx, job);
  if (job.type === "tv_reconcile") return reconcileTv(ctx);
  if (job.type === "tv_shadow_sync") return syncTvShadow(ctx);
  if (job.type === "tv_shadow_evaluate") return evaluateTvShadow(ctx, job);
  if (job.type === "indexer_feed_sync") return syncIndexerFeeds(ctx);
  if (job.type === "movie_dual_write_sync") return syncSeerrRequests(ctx, job);
  if (job.type === "movie_shadow_sync") return syncMovieShadow(ctx);
  if (job.type === "movie_shadow_evaluate") return evaluateMovieShadow(ctx, job);
  if (job.type === "movie_reconcile") return reconcileMovies(ctx);
  if (job.type === "reconcile") {
    return processReconcileJob(ctx, job);
  }
  if (job.type === "full_library_refresh") {
    return processFullLibraryRefreshJob(ctx, job);
  }
  if (job.type === "chapter_analysis") {
    return processChapterAnalysisJob(ctx, job);
  }
  if (job.type === "cover_generation") {
    return processCoverGenerationJob(ctx, job);
  }
  if (job.type === "metadata_hydration") {
    return processMetadataHydrationJob(ctx, job);
  }
  const unhandled: never = job.type;
  throw new Error(`Unsupported job type: ${unhandled}`);
}
