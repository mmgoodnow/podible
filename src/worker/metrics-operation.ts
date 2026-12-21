import type { JobStore } from "../db/job-store";
import type { OperationStore } from "../db/operations";
import type { CrossSeedRepo } from "../media/cross-seed-state";
import type { TransferMetricsRepo } from "../media/transfer-metrics";
import { storageRoots, type StorageRoots } from "../media/managed-roots";
import { stewardshipConnection } from "../media/torrent-stewardship";
import { metricsId } from "../db/operations";
import { LostLease } from "../runtime/lease";
import { collectTransferMetrics, metricReader, type TransferMetricsAdapters, type TransferSamples } from "../media/transfer-metrics-collect";
import { TRANSFER_METRICS_INTERVAL_MS } from "../media/transfer-metrics-types";
import { metricsWork } from "../db/operation-jobs";
import { lockSetsConflict, metricsLane } from "./locks";

const kind = "torrent_metrics_collect";
const { leaseMs } = metricsWork;
export { metricsId };
type Samples = {
  readSettings(): StorageRoots | null;
  transferMetrics: Pick<TransferMetricsRepo, "learnCachedTrackers" | "receipts" | "contents" | "record" |
    "inventory" | "writeRecord" | "inferTracker" | "finishCollection">;
  crossSeed: Pick<CrossSeedRepo, "registrationOwner" | "receipt">;
};

type Context = {
  repo: Pick<JobStore, "latestJobByType"> & {
    operations: Pick<OperationStore, "get" | "enqueue" | "claimIndependent" | "advance" | "renew">;
    forExecution(check: () => void): Samples & Pick<JobStore, "transaction">;
  };
  transferMetricsAdapters?: TransferMetricsAdapters;
  activeLocks?: Set<string>;
  shouldStop?: () => boolean;
};

// Both schedules use the same attribution snapshot and fixed telemetry fields.
// Only the independent clock commits its next deadline alongside the summary.
export function transferSamples(source: Samples, turn: Pick<JobStore, "transaction"> & { active(): void },
  adapters?: TransferMetricsAdapters, finish?: TransferSamples["finish"]): TransferSamples {
  const metrics = source.transferMetrics, crossSeed = source.crossSeed;
  const active = () => turn.active();
  const now = adapters?.now?.() ?? Date.now();
  const reader = metricReader(stewardshipConnection({ connection: adapters?.connection }), now, active);
  let receipts: Map<string, ReturnType<TransferMetricsRepo["receipts"]>[number]>;
  return {
    now, active, reader,
    readSettings() {
      const current = source.readSettings();
      return current && storageRoots(current);
    },
    learn(at) {
      turn.transaction(() => metrics.learnCachedTrackers(at));
      receipts = new Map(metrics.receipts().map(row => [row.command.operationId, row]));
    },
    page: after => metrics.inventory(after, 100),
    record: id => metrics.record(id),
    attribution(record) {
      const owner = crossSeed.registrationOwner({ clientId: record.client_id, nativeId: record.native_id });
      const receipt = owner ? receipts.get(owner) : undefined;
      return { crossSeed: !!receipt, contents: metrics.contents(record, receipt) };
    },
    bookReuse(clientId, nativeId) {
      const owner = crossSeed.registrationOwner({ clientId, nativeId });
      const receipt = owner ? crossSeed.receipt(owner) : null;
      return !!receipt && ["audio", "ebook"].includes(receipt.command.scope.media);
    },
    save(record, metric) {
      turn.transaction(() => {
        metrics.writeRecord(record, metric);
        if (metric.verified) for (const tracker of metric.trackers) metrics.inferTracker(tracker.host, null, metric.observedAt);
      });
    },
    finish: finish ?? ((at, reason) => turn.transaction(() => metrics.finishCollection(at, reason))),
  };
}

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
    await collectTransferMetrics(transferSamples(scoped, {
      active: assertActive, transaction: action => scoped.transaction(action),
    }, ctx.transferMetricsAdapters, (at, reason) => {
      if (lost) throw new LostLease("Transfer observation expired");
      ops.advance(claim, () => {
        scoped.transferMetrics.finishCollection(at, reason);
        return { to: "waiting", stage: "observe", deadline: started + TRANSFER_METRICS_INTERVAL_MS };
      });
    }));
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
