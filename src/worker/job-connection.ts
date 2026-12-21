import type { Database } from "bun:sqlite";
import type { JobStore } from "../db/job-store";
import { startJobs } from "../runtime/persistence/jobs";

// The job cutover check belongs to connection startup, not every timer or
// generation. Never cache scoped jobs: each claim has its own write fence.
const started = new WeakMap<Database, JobStore>();

export function workerJobs(db: Database) {
  let jobs = started.get(db);
  if (!jobs) {
    jobs = startJobs(db);
    started.set(db, jobs);
  }
  return jobs;
}
