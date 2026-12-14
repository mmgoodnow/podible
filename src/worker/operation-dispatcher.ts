import { withAgentUsageAccounting } from "../agent-usage";
import { underPressure } from "@podible/engine/retention";
import { acquisitionRoot } from "../media/formats";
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
import { mediaOperations } from "./media-adapters";
import { handlers as workload } from "./dispatcher";
import { feedDecisions } from "./feed-matching";
import { periodicPrefix } from "./periodic";
import { z } from "zod";
import { advanceBackfill } from "./backfill-operation";
import { stepSeed } from "../media/cross-seed";
import { advanceChapters } from "./chapter-operation";
const cooldown = z.object({
  v: z.literal(1), retries: z.number().int().nonnegative(), decisions: z.json(),
  feeds: z.record(z.string(), z.union([z.literal("committed"), z.object({
    status: z.number().int().nullable(), retryAt: z.number().nullable(), previous: z.string().nullable(),
  }).strict()])).default({}),
  research: z.record(z.string(), z.json()).default({}),
}).strict();
export type SyncReceipts = {
  feed(key: string): z.infer<typeof cooldown>["feeds"][string] | undefined;
  recordFeed(key: string, result: z.infer<typeof cooldown>["feeds"][string]): void;
  research(key: string): unknown;
  recordResearch(key: string, value: z.infer<ReturnType<typeof z.json>>): void;
};

type Options = {
  observeDisk?: typeof observeRetentionDisk;
  leaseMs?: number;
  processJob?: typeof import("./dispatcher").processJob;
  backfill?: Parameters<typeof advanceBackfill>[2];
  chapterDeps?: Parameters<typeof advanceChapters>[2];
  afterBatch?: Parameters<typeof mediaOperations>[1];
};
type Handler = (claim: Claim) => Promise<void>;

// Each call runs at most one lease; SQLite controls concurrency.
export function operationDispatcher(ctx: WorkerContext, options: Options = {}) {
  if (ctx.execution) throw new Error("Cannot combine application and journal execution");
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
      const syncReceipts: SyncReceipts = {
        feed: key => state.feeds[key],
        recordFeed(key, value) {
          state.feeds[key] = value;
          repo.operations.checkpoint(claim, state);
        },
        research: key => state.research[key],
        recordResearch(key, value) {
          state.research[key] = value;
          repo.operations.checkpoint(claim, state);
        },
      };
      let delay = 0;
      const wait = new Error("Operation waiting");
      try {
        await (options.processJob ?? workload[kind])({ ...ctx, repo, assertOperationActive: active, feedDecisions: decisions, syncReceipts,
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
      await (options.processJob ?? workload[kind])({ ...ctx, repo, activeLocks, maintenance, assertOperationActive: active }, job);
      return { to: "done" };
    });
  }
  const machines: Record<MachineJob, Handler> = {
    ...mediaOperations(ctx, options.afterBatch),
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
    kind, handle: isMachineJob(kind) && !options.processJob ? machines[kind] : jobPolicy[kind].mode === "maintenance" ? maintain(kind) : run(kind),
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
        if (jobPolicy[kind].periodic && !claim.failures && !claim.state_json && !ctx.repo.jobExecutionGeneration(jobId)) {
          const job = ctx.repo.getJob(jobId)!;
          const prefix = periodicPrefix({ ...job, dedupe_key: ctx.repo.jobDedupeKey(jobId) });
          const latest = prefix && ctx.repo.latestJobByDedupePrefix(job.type, prefix);
          if (latest && latest.id > jobId && (latest.status === "queued" || latest.status === "succeeded")) {
            ctx.repo.operations.advance(claim, () => ({ to: "done" }));
            return true;
          }
        }
        // Only defer an unstarted search. Never strand a transfer, import,
        // partial selection or an add awaiting acknowledgement.
        const storageRoot = acquisitionRoot(kind);
        if (storageRoot && options.observeDisk && claim.stage === jobPolicy[kind].stage && !claim.failures && claim.state_json === null) {
          const settings = ctx.getSettings();
          const root = storageRoot(settings);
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
