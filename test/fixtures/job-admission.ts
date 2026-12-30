import { operationRow } from "./operation-row";
import type { TestStores } from "./stores";
import type { Database } from "bun:sqlite";
import { workerStore } from "../../src/worker/connection";
import { createWorkerAdmission } from "../../src/worker/operation-admission";

// These fixtures exercise the normal selector but expect a service turn.
export function createAdmission(db: Database, locks: Set<string>, leaseMs?: number) {
  const poll = createWorkerAdmission(db, workerStore(db).familyIdentities, locks, leaseMs);
  return () => {
    const admitted = poll();
    if (admitted && "work" in admitted) throw Error("Expected a service turn");
    return admitted;
  };
}

// Observe the production selector under a savepoint. Make only the candidate
// due, preserving all other live leases and the real resource constraints.
export function admissionKeys({ db, jobs }: TestStores, receipt: number) {
  const undo = new Error("rollback probe");
  let keys: string[] | undefined;
  try {
    db.transaction(() => {
      const locks = new Set<string>();
      const run = operationRow(db, receipt)!.id;
      db.run("UPDATE operations SET due_ms=CASE WHEN id=? THEN 0 ELSE ? END WHERE status IN ('ready','waiting')",
        [run, Date.now()+3600000]);
      const slot = createWorkerAdmission(db, jobs.familyIdentities, locks)();
      try {
        if (slot?.claim.id === run) keys = [...locks].filter(key => key !== run);
      } finally { slot?.release(); }
      throw undo;
    })();
  } catch (error) { if (error !== undo) throw error; }
  return keys;
}
