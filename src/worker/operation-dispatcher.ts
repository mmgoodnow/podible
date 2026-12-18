import { acquisitionTurn, transferAttachment, transferStage } from "./transfer-wait";
import { withAgentUsageAccounting } from "../agent-usage";
import { isExecutionInterruption } from "../runtime/execution-control";
import { effectCheckpoint, validateStallMs } from "../runtime/execution-effects";
import { underPressure } from "@podible/engine/retention";
import { acquisitionRoot } from "../media/formats";
import type { observeRetentionDisk } from "../media/retention-filesystem";
import { ReuseStepFailure } from "../media/reuse-failure";
import { maintenanceReceipts } from "./maintenance-operation";
import { JOB_TYPES, isMachineJob, jobPolicy, type JobName, type MachineJob } from "../job-types";
import type { WorkerContext } from "./context";
import { createAdmission } from "./operation-admission";
import { runJobOperation, type JobClaim } from "./job-operation";
import { mediaOperations } from "./media-adapters";
import { processJob } from "./dispatcher";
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
  stallMs?: number;
  processJob?: typeof import("./dispatcher").processJob;
  backfill?: Parameters<typeof advanceBackfill>[2];
  chapterDeps?: Parameters<typeof advanceChapters>[2];
  afterBatch?: Parameters<typeof mediaOperations>[1];
};
type Handler = (claim: JobClaim) => Promise<void>;

export function machineHandlers(ctx: WorkerContext, options: Options = {}): Record<MachineJob, Handler> {
  return {
    ...mediaOperations(ctx, options.afterBatch),
    torrent_reuse_backfill: claim => advanceBackfill(ctx, claim, options.backfill),
    torrent_reuse: claim => runJobOperation(ctx.repo, claim,
      error => error instanceof ReuseStepFailure ? error.code : "seed-failed",
      async (repo, job, active) => {
        const watching = claim.stage === transferStage;
        const receipt = watching ? transferAttachment(claim) : JSON.parse(claim.state_json ?? "null");
        const turn = await acquisitionTurn(repo.operations,claim,waits =>
          stepSeed({ ...ctx, repo, assertOperationActive:active },job,claim.stage,receipt,(transfer,cursor) => {
            if (watching) waits.resumeGroup([transfer]);
            return waits.group([transfer],cursor);
          }));
        if (turn.parked) return turn.next;
        return turn.result === "done" ? { to:"done" } : turn.result;
      }),
    chapter_analysis: claim => advanceChapters(ctx, claim, options.chapterDeps),
  };
}

// Each call runs at most one lease; SQLite controls concurrency.
export function operationDispatcher(ctx: WorkerContext, options: Options = {}) {
  if (options.stallMs !== undefined) validateStallMs(options.stallMs);
  const locks = ctx.activeLocks ??= new Set();
  const nextJob = createAdmission(ctx.repo, locks, options.leaseMs);
  function run(kind: JobName): Handler {
    return claim => runJobOperation(ctx.repo, claim, kind + "-failed", async (repo, job, active) => {
      if (claim.stage !== jobPolicy[kind].stage || claim.kind !== kind)
        throw new Error("Invalid operation stage");
      const state = cooldown.parse(claim.state_json ? JSON.parse(claim.state_json) : { v: 1, retries: 0, decisions: {} });
      function save() {
        repo.operations.checkpoint(claim, state);
        effectCheckpoint();
      }
      const decisions = feedDecisions(state.decisions, next => {
        state.decisions = next;
        save();
      });
      const syncReceipts: SyncReceipts = {
        feed: key => state.feeds[key],
        recordFeed(key, value) {
          state.feeds[key] = value;
          save();
        },
        research: key => state.research[key],
        recordResearch(key, value) {
          state.research[key] = value;
          save();
        },
      };
      let delay = 0;
      const wait = new Error("Operation waiting");
      try {
        await (options.processJob ?? processJob)({ ...ctx, repo, assertOperationActive: active, feedDecisions: decisions, syncReceipts,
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
      const activeLocks = new Set(locks);
      if (claim.kind !== kind || claim.stage !== jobPolicy[kind].stage || !activeLocks.has("*"))
        throw new Error("Maintenance requires exclusive admission");
      const maintenance = maintenanceReceipts(repo.operations, claim, active);
      await (options.processJob ?? processJob)({ ...ctx, repo, activeLocks, maintenance, assertOperationActive: active }, job);
      return { to: "done" };
    });
  }
  const machines = machineHandlers(ctx,options);
  const routes = new Map<JobName, Handler>();
  for (const kind of JOB_TYPES) {
    if (isMachineJob(kind)) routes.set(kind, machines[kind]);
    else routes.set(kind, jobPolicy[kind].mode === "maintenance" ? maintain(kind) : run(kind));
  }
  return async () => {
    if (ctx.shouldStop?.()) return false;
    const admitted = nextJob();
    if (!admitted) return false;
    const { kind, claim, jobId, release } = admitted;
    const handle: Handler = routes.get(kind)!;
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
      const observeDisk = options.observeDisk;
      let preflight: JobClaim["preflight"];
      if (storageRoot && observeDisk && claim.stage === jobPolicy[kind].stage && !claim.failures && claim.state_json === null) {
        const settings = ctx.getSettings();
        const root = storageRoot(settings);
        if (root && settings.retention.minimumFreeBytes > 0) {
          // The disk probe itself may block. Start renewal before awaiting it.
          preflight = async () => {
            try {
              const disk = await observeDisk(root);
              // A new library may not have a directory yet. The transfer
              // still checks actual space on the destination before adding.
              if (disk.state === "unknown" || !underPressure(disk.availableBytes, settings.retention.minimumFreeBytes))
                return;
            } catch (error) {
              if (isExecutionInterruption(error)) throw error;
            }
            return { to: "waiting", stage: claim.stage, deadline: Date.now() + 60_000 };
          };
        }
      }
      // A model response is billable even if the job loses its lease mid-call.
      await withAgentUsageAccounting(ctx.repo, () => handle({ ...claim, stallMs: options.stallMs, preflight }));
    } finally {
      release();
      ctx.onAcquisitionChange?.();
    }
    return true;
  };
}
