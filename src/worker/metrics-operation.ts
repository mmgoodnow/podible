import type { Database } from "bun:sqlite";
import type { JobStore } from "../db/job-store";
import { settings } from "../runtime/persistence/accounts";
import { operations } from "../runtime/persistence/jobs";
import { crossSeed, transferMetrics } from "../runtime/persistence/transfers";
import { workerJobs } from "./job-connection";
import type { TransferMetricsRepo } from "../media/transfer-metrics";
import { storageRoots } from "../media/managed-roots";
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
type Context = {
  db: Database;
  transferMetricsAdapters?: TransferMetricsAdapters;
  activeLocks?: Set<string>;
  shouldStop?: () => boolean;
};

// Both schedules use the same attribution snapshot and fixed telemetry fields.
// Only the independent clock commits its next deadline alongside the summary.
export function transferSamples(db: Database, jobs: JobStore, active: () => void,
  adapters?: TransferMetricsAdapters, complete?: (finish: () => void) => void): TransferSamples {
  const guard = jobs.writeFence(db);
  const config = settings(db, guard), metrics = transferMetrics(db, jobs), seeds = crossSeed(db, guard);
  const now = adapters?.now?.() ?? Date.now();
  const reader = metricReader(stewardshipConnection({ connection: adapters?.connection }), now, active);
  let receipts: Map<string, ReturnType<TransferMetricsRepo["receipts"]>[number]>;
  return {
    now, active, reader,
    readSettings() {
      const current = config.readSettings();
      return current && storageRoots(current);
    },
    learn(at) {
      jobs.transaction(() => metrics.learnCachedTrackers(at));
      receipts = new Map(metrics.receipts().map(row => [row.command.operationId, row]));
    },
    page: after => metrics.inventory(after, 100),
    record: id => metrics.record(id),
    attribution(record) {
      const owner = seeds.registrationOwner({ clientId: record.client_id, nativeId: record.native_id });
      const receipt = owner ? receipts.get(owner) : undefined;
      return { crossSeed: !!receipt, contents: metrics.contents(record, receipt) };
    },
    bookReuse(clientId, nativeId) {
      const owner = seeds.registrationOwner({ clientId, nativeId });
      const receipt = owner ? seeds.receipt(owner) : null;
      return !!receipt && ["audio", "ebook"].includes(receipt.command.scope.media);
    },
    save(record, metric) {
      jobs.transaction(() => {
        metrics.writeRecord(record, metric);
        if (metric.verified) for (const tracker of metric.trackers) metrics.inferTracker(tracker.host, null, metric.observedAt);
      });
    },
    finish(at, reason) {
      const finish = () => metrics.finishCollection(at, reason);
      if (complete) complete(finish);
      else jobs.transaction(finish);
    },
  };
}

/** One durable clock, not a job per missed minute. Legacy calls still take the
 * same lane while they drain. No external mutation needs to be replayed. */
export async function observeTransfers(ctx: Context) {
  const { db } = ctx;
  const locks = ctx.activeLocks ??= new Set();
  if (ctx.shouldStop?.() || lockSetsConflict(locks, [metricsLane])) return false;
  const jobs = workerJobs(db);
  const ops = operations(db);
  const prior = ops.get(metricsId);
  if (!prior) {
    const legacy = jobs.latestJobByType(kind);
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
    if (lost || current?.status !== "running" || current.kind !== kind || current.input_json !== claim!.input_json ||
        current.lease !== claim!.lease || current.due_ms <= Date.now())
      throw new LostLease("Transfer observation expired");
  }
  const timer = setInterval(() => {
    try { if (!ops.renew(claim, leaseMs)) lost = true; }
    catch { lost = true; }
  }, leaseMs / 3);
  try {
    const scoped = jobs.guarded(assertActive);
    await collectTransferMetrics(transferSamples(db, scoped, assertActive, ctx.transferMetricsAdapters, finish => {
      if (lost) throw new LostLease("Transfer observation expired");
      ops.advance(claim, () => {
        finish();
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
    lost = true;
    clearInterval(timer);
    locks.delete(metricsLane);
  }
}
