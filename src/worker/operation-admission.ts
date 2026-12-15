import { FairAdmission, type Attempt } from "@podible/operations/admission";
import { metricsId, type Claim } from "../db/operations";
import { JOB_TYPES, jobPolicy, isOperationJob, type JobName } from "../job-types";
import type { BooksRepo } from "../repo";
import { jobAdmissionBlocked, jobLockKeys, lockSetsConflict } from "./locks";

// The dispatcher and the independent observation timer share a worker's
// lock set. A pending turn isn't a lock and must not impersonate ownership.
const schedulers = new WeakMap<Set<string>, FairAdmission<JobName>>();
export function exclusivePending(locks: Set<string>) {
  return schedulers.get(locks)?.draining ?? false;
}

export function createAdmission(repo: BooksRepo, locks: Set<string>, leaseMs?: number) {
  // Rotation is dispatcher-local, even when a replacement worker inherits
  // the same lock set. The metrics timer only observes the current drain.
  const scheduler = new FairAdmission(JOB_TYPES);
  schedulers.set(locks, scheduler);
  return () => {
    if (locks.has("*")) return null;
    const due = repo.operations.dueJobs();
    return scheduler.next(kind => due.has(kind) ? attemptJob(repo, kind, locks, leaseMs) : null);
  };
}

export function resources(repo: BooksRepo, job: NonNullable<ReturnType<BooksRepo["getJob"]>>) {
  if (!isOperationJob(job.type)) throw new Error("Unconverted operation job");
  return jobPolicy[job.type].exclusive ? ["*"] : jobLockKeys(repo, job);
}

export function claimJob(repo: BooksRepo, kind: JobName, leaseMs?: number, local = new Set<string>()) {
  const result = attemptJob(repo, kind, local, leaseMs);
  return result === "drain" ? null : result;
}

function attemptJob(repo: BooksRepo, kind: JobName, local: Set<string>, leaseMs = 90_000): Attempt<Claim> {
  const concurrency = jobPolicy[kind].concurrency;
  let drain = false;
  const claim = repo.operations.claimJob(kind, { concurrency, leaseMs }, busy => {
    const locks = new Set(local);
    for (const id of busy) {
      const job = repo.getJob(id);
      if (!job) throw new Error("Missing running operation job");
      for (const key of resources(repo, job)) locks.add(key);
    }
    return id => {
      // Don't skip ahead within a mixed-resource queue either.
      if (drain || locks.has("*")) return false;
      const job = repo.getJob(id);
      if (local.has("job:" + id) || !job || job.type !== kind) return false;
      const keys = resources(repo, job);
      if (!keys.length && jobPolicy[kind].resource !== "none") return false;
      if (jobAdmissionBlocked(repo, job)) return false;
      if (keys.includes("*")) {
        // Busy includes unkeyed jobs, but not independent observations.
        const metrics = repo.operations.get(metricsId);
        drain = busy.length > 0 || lockSetsConflict(locks, keys) ||
          (metrics?.status === "running" && metrics.due_ms > Date.now());
        return !drain;
      }
      return !lockSetsConflict(locks, keys);
    };
  });
  return drain ? "drain" : claim;
}
