import { ReuseStepFailure } from "../media/reuse-failure";
import { maintenanceReceipts } from "./maintenance-operation";
import { jobLockKeys } from "./locks";
import { operationStarts, type OperationJob } from "../job-types";
import type { Claim } from "../db/operations";
import type { WorkerContext } from "./context";
import { jobOperationInput } from "../db/operation-jobs";
import { withExecutionEffects } from "../runtime/execution-effects";
import { claimJob, resources } from "./operation-admission";
import { runJobOperation } from "./job-operation";
import { advanceBook, advanceBookDownload } from "./book-operation";
import { handlers as workload } from "./dispatcher";
import { feedDecisions } from "./feed-matching";
import { z } from "zod";
import { advanceBackfill } from "./backfill-operation";
import { stepSeed } from "../media/cross-seed";
import { advanceChapters } from "./chapter-operation";
import { advanceMovie } from "./movie-operation";
import { advanceTv } from "./tv-operation";
const cooldown = z.object({ v: z.literal(1), retries: z.number().int().nonnegative(), decisions: z.json() }).strict();

type Options = {
  leaseMs?: number;
  backfill?: Parameters<typeof advanceBackfill>[2];
  chapterDeps?: Parameters<typeof advanceChapters>[2];
  afterBatch?: Parameters<typeof advanceTv>[3];
};
type Handler = (claim: Claim) => Promise<void>;

// Construct only on an isolated application database. Never race a journal
// reconciler. Each call runs at most one lease; SQLite controls concurrency.
export function operationDispatcher(ctx: WorkerContext, options: Options = {}) {
  if (ctx.execution) throw new Error("Cannot combine application and journal execution");
  ctx.repo.useOperationJobs();
  const locks = ctx.activeLocks ??= new Set();
  function run(kind: OperationJob): Handler {
    return claim => runJobOperation(ctx.repo, claim, kind + "-failed", async (repo, job, active) => {
      if (claim.stage !== operationStarts[kind].stage || claim.kind !== kind)
        throw new Error("Invalid operation stage");
      const state = cooldown.parse(claim.state_json ? JSON.parse(claim.state_json) : { v: 1, retries: 0, decisions: {} });
      const decisions = feedDecisions(state.decisions, next => {
        state.decisions = next;
        repo.operations.checkpoint(claim, state);
      });
      let delay = 0;
      const wait = new Error("Operation waiting");
      try {
        await workload[kind]({ ...ctx, repo, assertOperationActive: active, feedDecisions: decisions,
          deferProvider(ms) {
            active();
            delay = Math.max(1000, Math.ceil(ms));
            throw wait;
          },
        }, job);
        return { to: "done" };
      } catch (error) {
        if (error !== wait) throw error;
        return { to: "waiting", stage: claim.stage, deadline: Date.now() + delay,
          state: { ...state, retries: state.retries + 1 } };
      }
    });
  }
  function maintain(kind: OperationJob): Handler {
    return claim => runJobOperation(ctx.repo, claim, kind + "-failed", async (repo, job, active) => {
      const activeLocks = new Set(jobLockKeys(repo, job));
      if (claim.stage !== "maintain" || claim.kind !== kind || !activeLocks.has("*"))
        throw new Error("Maintenance requires exclusive admission");
      const maintenance = maintenanceReceipts(repo.operations, claim, active);
      await workload[kind]({ ...ctx, repo, activeLocks, maintenance, assertOperationActive: active }, job);
      return { to: "done" };
    });
  }
  const handlers: Record<OperationJob, Handler> = {
    movie_acquire: claim => advanceMovie(ctx, claim, ctx.movieServices),
    tv_acquire: claim => advanceTv(ctx, claim, ctx.tvServices, options.afterBatch),
    acquire: claim => advanceBook(ctx, claim),
    download: claim => advanceBookDownload(ctx, claim),
    import: run("import"),
    torrent_reuse_backfill: claim => advanceBackfill(ctx, claim, options.backfill),
    torrent_reuse: claim => runJobOperation(ctx.repo, claim,
      error => error instanceof ReuseStepFailure ? error.code : "seed-failed",
      async (repo, job, active) => {
        const result = await stepSeed({ ...ctx, repo, assertOperationActive: active }, job, claim.stage, claim.state_json);
        return result === "done" ? { to: "done" } : result;
      }),
    chapter_analysis: claim => advanceChapters(ctx, claim, options.chapterDeps),
    movie_reconcile: run("movie_reconcile"),
    tv_reconcile: run("tv_reconcile"),
    reconcile: run("reconcile"),
    full_library_refresh: run("full_library_refresh"),
    cover_generation: run("cover_generation"),
    screen_issue_diagnosis: run("screen_issue_diagnosis"),
    torrent_metrics_collect: run("torrent_metrics_collect"),
    tv_sync: run("tv_sync"),
    movie_dual_write_sync: run("movie_dual_write_sync"),
    tv_shadow_sync: run("tv_shadow_sync"),
    movie_shadow_sync: run("movie_shadow_sync"),
    tv_shadow_evaluate: run("tv_shadow_evaluate"),
    movie_shadow_evaluate: run("movie_shadow_evaluate"),
    indexer_feed_sync: run("indexer_feed_sync"),
    tv_feed_match: run("tv_feed_match"),
    movie_feed_match: run("movie_feed_match"),
    book_feed_match: run("book_feed_match"),
    torrent_reuse_feed: run("torrent_reuse_feed"),
    retention_cleanup: maintain("retention_cleanup"),
    tv_retention_cleanup: maintain("tv_retention_cleanup"),
    tv_retention_pressure: maintain("tv_retention_pressure"),
    torrent_stewardship_collect: maintain("torrent_stewardship_collect"),
    metadata_hydration: run("metadata_hydration"),
  };
  const kinds = Object.keys(handlers) as OperationJob[];
  let position = 0;
  return async () => {
    if (ctx.shouldStop?.()) return false;
    const due = ctx.repo.operations.dueJobs();
    for (let i = 0; i < kinds.length; i++) {
      const kind = kinds[position]!;
      position = (position + 1) % kinds.length;
      if (!due.has(kind)) continue;
      const claim = claimJob(ctx.repo, kind, options.leaseMs, locks);
      if (!claim) continue;
      const { jobId } = jobOperationInput.parse(JSON.parse(claim.input_json));
      const keys = resources(ctx.repo, ctx.repo.getJob(jobId)!);
      // Even a cancelled lease cannot release local resources until its I/O exits.
      keys.push("job:" + jobId);
      for (const key of keys) locks.add(key);
      try {
        await withExecutionEffects({ jobId, runId: claim.id, stepName: claim.stage, signal: new AbortController().signal },
          () => handlers[kind](claim));
      } finally {
        for (const key of keys) locks.delete(key);
        ctx.onAcquisitionChange?.();
      }
      return true;
    }
    return false;
  };
}
