import { operationStarts, type OperationJob } from "../job-types";
import type { Claim } from "../db/operations";
import type { WorkerContext } from "./context";
import { claimJob } from "./operation-admission";
import { runJobOperation } from "./job-operation";
import { advanceBook, advanceBookDownload } from "./book-operation";
import { processImportJob } from "./imports";
import { advanceBackfill } from "./backfill-operation";
import { stepSeed } from "../media/cross-seed";
import { advanceChapters } from "./chapter-operation";
import { advanceMovie } from "./movie-operation";
import { advanceTv } from "./tv-operation";
import { reconcileMovies } from "../movies/maintenance";
import { reconcileTv } from "../tv/maintenance";
import { processMetadataHydrationJob } from "./metadata-hydration";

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
  function reconcile(kind: OperationJob, work: typeof processMetadataHydrationJob): Handler {
    return claim => runJobOperation(ctx.repo, claim, kind + "-failed", async (repo, job, active) => {
      if (claim.stage !== operationStarts[kind].stage || claim.kind !== kind)
        throw new Error("Invalid reconciliation operation");
      await work({ ...ctx, repo, assertOperationActive: active }, job);
      return { to: "done" };
    });
  }
  const handlers: Record<OperationJob, Handler> = {
    movie_acquire: claim => advanceMovie(ctx, claim, ctx.movieServices),
    tv_acquire: claim => advanceTv(ctx, claim, ctx.tvServices, options.afterBatch),
    acquire: claim => advanceBook(ctx, claim),
    download: claim => advanceBookDownload(ctx, claim),
    import: reconcile("import", processImportJob),
    torrent_reuse_backfill: claim => advanceBackfill(ctx, claim, options.backfill),
    torrent_reuse: claim => runJobOperation(ctx.repo, claim, "seed-failed", async (repo, job, active) => {
      const result = await stepSeed({ ...ctx, repo, assertOperationActive: active }, job, claim.stage, claim.state_json);
      return result === "done" ? { to: "done" } : result;
    }),
    chapter_analysis: claim => advanceChapters(ctx, claim, options.chapterDeps),
    movie_reconcile: reconcile("movie_reconcile", reconcileMovies),
    tv_reconcile: reconcile("tv_reconcile", reconcileTv),
    metadata_hydration: reconcile("metadata_hydration", processMetadataHydrationJob),
  };
  const kinds = Object.keys(handlers) as OperationJob[];
  let position = 0;
  return async () => {
    if (ctx.shouldStop?.()) return false;
    for (let i = 0; i < kinds.length; i++) {
      const kind = kinds[position]!;
      position = (position + 1) % kinds.length;
      const claim = claimJob(ctx.repo, kind, options.leaseMs);
      if (!claim) continue;
      await handlers[kind](claim);
      return true;
    }
    return false;
  };
}
