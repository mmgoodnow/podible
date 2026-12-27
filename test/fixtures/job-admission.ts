import type { Database } from "bun:sqlite";
import { workerJobs } from "../../src/worker/job-connection";
import { createWorkerAdmission } from "../../src/worker/operation-admission";

// These fixtures exercise the normal selector but expect a job-backed turn.
export function createAdmission(db: Database, locks: Set<string>, leaseMs?: number) {
  const poll = createWorkerAdmission(db, workerJobs(db).familyIdentities, locks, leaseMs);
  return () => {
    const admitted = poll();
    if (admitted && "work" in admitted) throw Error("Expected a job-backed turn");
    return admitted;
  };
}
