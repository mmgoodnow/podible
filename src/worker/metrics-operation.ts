import type { Stores } from "../runtime/capabilities";
import type { Execution } from "../runtime/store-ports";
import type { WorkerServices } from "./context";
import { metricsId } from "../db/operations";
import { LostLease } from "../runtime/lease";
import { collectTransferMetrics } from "../media/transfer-metrics-collect";
import { TRANSFER_METRICS_INTERVAL_MS } from "../media/transfer-metrics-types";
import { metricsWork } from "../db/operation-jobs";
import { lockSetsConflict, metricsLane } from "./locks";

const kind = "torrent_metrics_collect";
const { leaseMs } = metricsWork;
export { metricsId };
type Context = Stores<"operations" | "latestJobByType" | "transferMetrics"> & {
  repo: Execution<Parameters<typeof collectTransferMetrics>[0]>;
} & Pick<WorkerServices, "transferMetricsAdapters" | "activeLocks" | "shouldStop">;

/** One durable clock, not a job per missed minute. Legacy calls still take the
 * same lane while they drain. No external mutation needs to be replayed. */
export async function observeTransfers(ctx: Context) {
  const { repo } = ctx;
  const locks = ctx.activeLocks ??= new Set();
  if (ctx.shouldStop?.() || lockSetsConflict(locks, [metricsLane])) return false;
  const ops = repo.operations;
  const prior = ops.get(metricsId);
  if (!prior) {
    const legacy = repo.latestJobByType(kind);
    if (legacy && ["queued", "running"].includes(legacy.status)) return false;
    ops.enqueue(metricsId, kind, "observe", { v: 1 });
  } else if (prior.due_ms > Date.now()) return false;
  const claim = ops.claimIndependent(metricsWork, metricsId);
  if (!claim) return false;
  locks.add(metricsLane);
  const started = Date.now();
  let lost = false;
  function assertActive() {
    const current = ops.get(metricsId);
    if (lost || !current || current.lease !== claim!.lease || current.due_ms <= Date.now())
      throw new LostLease("Transfer observation expired");
  }
  const timer = setInterval(() => {
    try { if (!ops.renew(claim, leaseMs)) lost = true; }
    catch { lost = true; }
  }, leaseMs / 3);
  try {
    const scoped = repo.forExecution(assertActive);
    await collectTransferMetrics(scoped, { ...ctx.transferMetricsAdapters, assertActive }, (at, reason) => {
      if (lost) throw new LostLease("Transfer observation expired");
      ops.advance(claim, () => {
        repo.transferMetrics.finishCollection(at, reason);
        return { to: "waiting", stage: "observe", deadline: started + TRANSFER_METRICS_INTERVAL_MS };
      });
    });
    return true;
  } catch (error) {
    if (!lost && !(error instanceof LostLease)) {
      // Following a second failure, resume at normal cadence; observations
      // describe the latest counters rather than a backlog of obligations.
      ops.advance(claim, () => claim.failures === 0
        ? { to: "retry", at: Date.now() + 5000, limit: 2, reason: "observation-failed" }
        : { to: "waiting", stage: "observe", deadline: Date.now() + TRANSFER_METRICS_INTERVAL_MS,
            state: { v: 1, error: "observation-failed" } });
    }
    throw error;
  } finally {
    clearInterval(timer);
    locks.delete(metricsLane);
  }
}
