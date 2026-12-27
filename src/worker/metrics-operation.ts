import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../db/library-store";
import { settings } from "../runtime/persistence/accounts";
import { operations } from "../runtime/persistence/operations";
import { crossSeed, transferMetrics } from "../runtime/persistence/transfers";
import { workerStore } from "./connection";
import type { TransferMetricsRepo } from "../media/transfer-metrics";
import { storageRoots } from "../media/managed-roots";
import { stewardshipConnection } from "../media/torrent-stewardship";
import { metricsId } from "../db/operations";
import { executeOperation } from "./operation-dispatcher";
import { collectTransferMetrics, metricReader, type TransferMetricsAdapters, type TransferSamples } from "../media/transfer-metrics-collect";
import { TRANSFER_METRICS_INTERVAL_MS } from "../media/transfer-metrics-types";
import { metricsWork } from "../db/service-operations";
import { claimObservation, exclusivePending } from "./operation-admission";

const { kind } = metricsWork;
export { metricsId };
type Context = {
  db: Database;
  transferMetricsAdapters?: TransferMetricsAdapters;
  activeLocks?: Set<string>;
  shouldStop?: () => boolean;
};

function transferSamples(db: Database, repository: LibraryStore, active: () => void,
  adapters: TransferMetricsAdapters | undefined, complete: (finish: () => void) => void): TransferSamples {
  const guard = repository.writeFence(db);
  const config = settings(db, guard), metrics = transferMetrics(db, repository), seeds = crossSeed(db, guard);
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
      repository.transaction(() => metrics.learnCachedTrackers(at));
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
      repository.transaction(() => {
        metrics.writeRecord(record, metric);
        if (metric.verified) for (const tracker of metric.trackers) metrics.inferTracker(tracker.host, null, metric.observedAt);
      });
    },
    finish: (at, reason) => complete(() => metrics.finishCollection(at, reason)),
  };
}

/** One durable clock, not a job per missed minute. */
export async function observeTransfers(ctx: Context) {
  const { db } = ctx;
  const locks = ctx.activeLocks ??= new Set();
  if (ctx.shouldStop?.() || exclusivePending(locks)) return false;
  const repository = workerStore(db);
  const ops = operations(db);
  const prior = ops.get(metricsId);
  if (!prior) ops.enqueue(metricsId, kind, "observe", { v: 1 });
  else if (prior.due_ms > Date.now()) return false;
  const reservation = claimObservation(db, locks);
  if (!reservation) return false;
  const started = Date.now();
  await executeOperation(db, reservation, async (_, turn) => {
    const scoped = repository.guarded(turn.check);
    let finish: (() => void) | undefined;
    await collectTransferMetrics(transferSamples(db, scoped, turn.active, ctx.transferMetricsAdapters, save => { finish = save; }));
    return () => {
      if (!finish) throw Error("Missing transfer observation");
      finish();
      return { to: "waiting", stage: "observe", deadline: started + TRANSFER_METRICS_INTERVAL_MS };
    };
  }, {
    // Only the latest counters matter. Resume normal cadence after two failures.
    retry: claim => claim.failures === 0
      ? { to: "retry", at: Date.now() + 5000, limit: 2, reason: "observation-failed" }
      : { to: "waiting", stage: "observe", deadline: Date.now() + TRANSFER_METRICS_INTERVAL_MS,
          state: { v: 1, error: "observation-failed" } },
  });
  return true;
}
