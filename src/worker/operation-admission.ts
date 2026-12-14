import { jobPolicy, type JobName } from "../job-types";
import type { BooksRepo } from "../repo";
import { jobAdmissionBlocked, jobLockKeys, lockSetsConflict } from "./locks";

export function claimJob(repo: BooksRepo, kind: JobName, leaseMs = 90_000) {
  const concurrency = jobPolicy[kind].concurrency;
  return repo.operations.claimJob(kind, { concurrency, leaseMs }, busy => {
    const locks = new Set<string>();
    for (const id of busy) {
      const job = repo.getJob(id);
      if (!job) throw new Error("Missing running operation job");
      for (const key of jobLockKeys(repo, job)) locks.add(key);
    }
    return id => {
      const job = repo.getJob(id);
      if (!job || job.type !== kind || repo.hasJobCommand(id)) return false;
      const keys = jobLockKeys(repo, job);
      if (!keys.length && jobPolicy[kind].resource !== "none") return false;
      return !jobAdmissionBlocked(repo, job) && !lockSetsConflict(locks, keys);
    };
  });
}
