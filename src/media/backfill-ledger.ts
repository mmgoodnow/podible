import { createHash } from "node:crypto";
import type { SyncTransactionCallback } from "../db-transaction";
import {
  backfillSummarySchema, inventorySchema, key, latestKey, targetKey, targetSchema, totals,
  type Snapshot, type Target, type TargetProgress,
} from "./backfill-progress";

type Counts = { queued: number; skipped: number };
type Ledger = {
  active(): void;
  transaction<T>(action: SyncTransactionCallback<T>): T;
  getJsonState<T>(key: string): T | null;
  setJsonState(key: string, value: unknown): void;
};

const digest = (text: string) => createHash("sha256").update(text).digest("hex");

/** Scope every marker and receipt to the pinned request; never publish a generic state port. */
export function backfillLedger(store: Ledger, requestId: string, jobId: number) {
  const prefix = key(requestId);
  const batch = (step: string) => prefix + ":batch:" + digest(step);
  function active() {
    store.active();
    if (store.getJsonState(latestKey) !== requestId) throw new Error("Backfill superseded");
  }
  function summary() {
    active();
    const state = backfillSummarySchema.parse(store.getJsonState(prefix));
    if (state.jobId !== jobId || state.requestId !== requestId || state.status === "completed")
      throw new Error("Backfill progress changed");
    return state;
  }
  function progress(index: number) {
    active();
    return targetSchema.parse(store.getJsonState(targetKey(requestId, index)));
  }
  function receipt(step: string) {
    active();
    return store.getJsonState<Counts>(batch(step));
  }
  return {
    active, summary, progress, receipt,
    snapshot: () => inventorySchema.parse(store.getJsonState(prefix + ":snapshot")),
    inventory(create: () => Snapshot) {
      return store.transaction(() => {
        const current = summary();
        const prior = store.getJsonState<Snapshot>(prefix + ":snapshot");
        const inventory = prior ? inventorySchema.parse(prior) : create();
        current.status = "running";
        current.total = inventory.targets.length;
        store.setJsonState(prefix + ":snapshot", inventory);
        for (const [index, target] of inventory.targets.entries()) if (!store.getJsonState(targetKey(requestId, index))) {
          store.setJsonState(targetKey(requestId, index), {
            scope: target.scope, title: target.title, retainedDone: false, retainedQueued: 0, retainedSkipped: 0,
            providers: [{key: "discovery:" + target.scope.media, provider: "Indexer discovery", status: "pending",
              queued: 0, skipped: 0, error: null, retryAt: null}],
          });
        }
        store.setJsonState(prefix, current);
        return inventory;
      });
    },
    record(step: string, scope: Target["scope"], ids: number[], considered: number,
      enqueue: (scope: Target["scope"], ids: number[]) => number) {
      return store.transaction(() => {
        const previous = receipt(step);
        if (previous) return previous;
        const queued = enqueue(scope, ids);
        const result = { queued, skipped: considered - queued };
        store.setJsonState(batch(step), result);
        return result;
      });
    },
    update(index: number, change: (target: TargetProgress) => void, marker?: string) {
      store.transaction(() => {
        const state = summary();
        const markerKey = marker ? prefix + ":record:" + digest(index + ":" + marker) : null;
        if (markerKey && store.getJsonState(markerKey)) return;
        const target = progress(index), previous = totals(target);
        change(target);
        const next = totals(target);
        for (const field of ["queued", "skipped", "errors", "scanned"] as const) state[field] += next[field] - previous[field];
        state.updatedAt = new Date().toISOString();
        store.setJsonState(targetKey(requestId, index), target);
        store.setJsonState(prefix, state);
        if (markerKey) store.setJsonState(markerKey, true);
      });
    },
    finish(waiting: boolean) {
      const next = summary();
      next.status = waiting ? "waiting" : next.errors ? "failed" : "completed";
      next.updatedAt = new Date().toISOString();
      store.setJsonState(prefix, next);
      const { errors, scanned, total } = next;
      return { errors, scanned, total };
    },
  };
}
