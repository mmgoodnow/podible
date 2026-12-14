import { withAgentUsageAccounting } from "../agent-usage";
import { underPressure } from "@podible/engine/retention";
import type { observeRetentionDisk } from "../media/retention-filesystem";
import { ReuseStepFailure } from "../media/reuse-failure";
import { maintenanceReceipts } from "./maintenance-operation";
import { jobLockKeys } from "./locks";
import { JOB_TYPES, isMachineJob, jobPolicy, type JobName, type MachineJob } from "../job-types";
import type { Claim } from "../db/operations";
import type { WorkerContext } from "./context";
import { jobOperationInput } from "../db/operation-jobs";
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
  observeDisk?: typeof observeRetentionDisk;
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
  function run(kind: JobName): Handler {
    return claim => runJobOperation(ctx.repo, claim, kind + "-failed", async (repo, job, active) => {
      if (claim.stage !== jobPolicy[kind].stage || claim.kind !== kind)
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
  function maintain(kind: JobName): Handler {
    return claim => runJobOperation(ctx.repo, claim, kind + "-failed", async (repo, job, active) => {
      const activeLocks = new Set(jobLockKeys(repo, job));
      if (claim.kind !== kind || claim.stage !== jobPolicy[kind].stage || !activeLocks.has("*"))
        throw new Error("Maintenance requires exclusive admission");
      const maintenance = maintenanceReceipts(repo.operations, claim, active);
      await workload[kind]({ ...ctx, repo, activeLocks, maintenance, assertOperationActive: active }, job);
      return { to: "done" };
    });
  }
  const machines: Record<MachineJob, Handler> = {
    movie_acquire: claim => advanceMovie(ctx, claim, ctx.movieServices),
    tv_acquire: claim => advanceTv(ctx, claim, ctx.tvServices, options.afterBatch),
    acquire: claim => advanceBook(ctx, claim),
    download: claim => advanceBookDownload(ctx, claim),
    torrent_reuse_backfill: claim => advanceBackfill(ctx, claim, options.backfill),
    torrent_reuse: claim => runJobOperation(ctx.repo, claim,
      error => error instanceof ReuseStepFailure ? error.code : "seed-failed",
      async (repo, job, active) => {
        const result = await stepSeed({ ...ctx, repo, assertOperationActive: active }, job, claim.stage, claim.state_json);
        return result === "done" ? { to: "done" } : result;
      }),
    chapter_analysis: claim => advanceChapters(ctx, claim, options.chapterDeps),
  };
  const routes = JOB_TYPES.map(kind => ({
    kind, handle: isMachineJob(kind) ? machines[kind] : jobPolicy[kind].mode === "maintenance" ? maintain(kind) : run(kind),
  }));
  let position = 0;
  return async () => {
    if (ctx.shouldStop?.()) return false;
    const due = ctx.repo.operations.dueJobs();
    for (let i = 0; i < routes.length; i++) {
      const { kind, handle } = routes[position]!;
      position = (position + 1) % routes.length;
      if (!due.has(kind)) continue;
      const claim = claimJob(ctx.repo, kind, options.leaseMs, locks);
      if (!claim) continue;
      const { jobId } = jobOperationInput.parse(JSON.parse(claim.input_json));
      const keys = resources(ctx.repo, ctx.repo.getJob(jobId)!);
      // Even a cancelled lease cannot release local resources until its I/O exits.
      keys.push("job:" + jobId);
      for (const key of keys) locks.add(key);
      try {
        // Only defer an unstarted search. Never strand a transfer, import,
        // partial selection or an add awaiting acknowledgement.
        if (options.observeDisk && (kind === "acquire" || kind === "movie_acquire" || kind === "tv_acquire") &&
            claim.stage === jobPolicy[kind].stage && !claim.failures && claim.state_json === null) {
          const settings = ctx.getSettings();
          const root = kind === "acquire" ? settings.libraryRoot :
            kind === "movie_acquire" ? settings.movies.managedRoot : settings.tv.managedRoot;
          if (root && settings.retention.minimumFreeBytes > 0) {
            const disk = await options.observeDisk(root);
            if (disk.state === "known" && underPressure(disk.availableBytes, settings.retention.minimumFreeBytes)) {
              ctx.repo.operations.advance(claim, () => ({ to: "waiting", stage: claim.stage, deadline: Date.now() + 60_000 }));
              return true;
            }
          }
        }
        // A model response is billable even if the job loses its lease mid-call.
        await withAgentUsageAccounting(ctx.repo, () => handle(claim));
      } finally {
        for (const key of keys) locks.delete(key);
        ctx.onAcquisitionChange?.();
      }
      return true;
    }
    return false;
  };
}
