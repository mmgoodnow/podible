import type { Database } from "bun:sqlite";
import { JobStore } from "../../db/job-store";
import { ItemJobs } from "../../db/lifecycle/item-jobs";
import { OperationStore } from "../../db/operations";
import { retention } from "./lifecycle";

export function startJobs(db: Database, beforeWrite: () => void = () => {}) {
  return new JobStore(db, beforeWrite);
}

export function operations(db: Database, beforeWrite: () => void = () => {}) {
  return new OperationStore(db, beforeWrite);
}

export function itemJobs(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  return new ItemJobs(db, jobs, guard, retention(db, guard));
}
