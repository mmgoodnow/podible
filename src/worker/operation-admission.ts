import { jobPolicy, isOperationJob, operationStarts, type OperationJob } from "../job-types";
import type { BooksRepo } from "../repo";
import { jobAdmissionBlocked, jobLockKeys, lockSetsConflict } from "./locks";

export function resources(repo: BooksRepo, job: NonNullable<ReturnType<BooksRepo["getJob"]>>) {
  if (!isOperationJob(job.type)) throw new Error("Unconverted operation job");
  const policy = operationStarts[job.type];
  return "exclusive" in policy && policy.exclusive ? ["*"] : jobLockKeys(repo, job);
}

export function claimJob(repo: BooksRepo, kind: OperationJob, leaseMs = 90_000, local = new Set<string>()) {
  const concurrency = jobPolicy[kind].concurrency;
  return repo.operations.claimJob(kind, { concurrency, leaseMs }, busy => {
    const locks = new Set(local);
    for (const id of busy) {
      const job = repo.getJob(id);
      if (!job) throw new Error("Missing running operation job");
      for (const key of resources(repo, job)) locks.add(key);
    }
    return id => {
      const job = repo.getJob(id);
      if (local.has("job:" + id) || !job || job.type !== kind || repo.hasJobCommand(id)) return false;
      const keys = resources(repo, job);
      if (keys.includes("*") && busy.length) return false;
      if (!keys.length && jobPolicy[kind].resource !== "none") return false;
      return !jobAdmissionBlocked(repo, job) && !lockSetsConflict(locks, keys);
    };
  });
}
