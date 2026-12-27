import type { Database } from "bun:sqlite";
import type { Schedule } from "@podible/operations/scheduler";
import { OperationStore } from "../../src/db/operations";
import { operationSnapshot } from "../../src/db/operation-schedule";

type Entry = Omit<Schedule<string>, "binding" | "dueAt" | "running" | "id">;

// A new set of registrations with unrelated opaque ids and disjoint names.
// Use the production transaction, snapshot, exact-id lease and wake fences.
export function opaqueSchedule(db: Database, clock: () => number, locks = new Set<string>(), bound = 8) {
  const ops = new OperationStore(db, () => {}, clock);
  const scheduler = ops.scheduler(now => operationSnapshot(db, now).map(row => ({
    ...JSON.parse(row.input_json) as Entry, id: row.id, binding: row.kind,
    dueAt: row.due_ms, running: row.status === "running",
  })), locks, bound);
  function enqueue(id: string, lane: number, changes: Partial<Entry> = {}, notBefore = clock()) {
    const entry: Entry = { lane, priority: 1, leaseMs: 100, limits: [], resources: [], ...changes };
    return ops.enqueue(id, ["amber", "sable", "zinc"][lane]!, "go", entry, { notBefore });
  }
  return { ops, scheduler, enqueue };
}
