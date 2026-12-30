import type { Claim, IndependentWork, OperationStore } from "../../src/db/operations";
import { operationSnapshot } from "../../src/db/operation-schedule";
import { isServiceKind } from "../../src/service-operations";
import type { Database } from "bun:sqlite";

// Receipts now identify rows in operations directly, including after a restart.
export function operationRow(db: Database, receipt: number) {
  return db.query<{ id: string; generation: number; dedupe_key: string | null }, [number]>(
    "SELECT id, generation, dedupe_key FROM operations WHERE receipt=?",
  ).get(receipt);
}

// Store-level lease tests supply one registration to the production scheduler.
export function claimOperation(store: OperationStore, kind: string, options: { leaseMs: number; concurrency: number; id?: string; accepts?: IndependentWork["accepts"] }): Claim | null {
  const { id, concurrency, leaseMs } = options;
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 1 || !Number.isSafeInteger(concurrency) || concurrency < 1)
    throw new Error("Invalid operation limits");
  // Single-registration store clients use the same snapshot and selector.
  // An exact-id request narrows contenders, never the live capacity count.
  const slot = store.scheduler(now => operationSnapshot(store["db"], now).flatMap(row => {
    if (row.kind !== kind || (row.due_ms <= now && id !== undefined && row.id !== id)) return [];
    return [{
      id: row.id, dueAt: row.due_ms, running: row.status === "running", lane: 0, priority: 0,
      limits: [{ key: kind, max: concurrency }], resources: [], leaseMs,
      get binding() {
        if (options.accepts && (isServiceKind(row.kind) || !options.accepts(row)))
          throw new Error("Invalid independent operation");
        return row.id;
      },
    }];
  }), new Set(), 1).claim();
  if (!slot) return null;
  slot.release();
  return slot.claim;
}
