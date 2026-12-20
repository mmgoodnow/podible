import type { Access } from "../runtime/store-ports";
import { FairAdmission, Reservations } from "@podible/operations/admission";
import { metricsId } from "../db/operations";
import { JOB_TYPES, isOperationJob, jobPolicy, type JobName } from "../job-types";
import { jobResources } from "./locks";

// The dispatcher and the independent observation timer share a worker's
// lock set. Rotation is dispatcher-local; actual I/O survives a handoff.
type AdmissionStores = Access<"operations" | "getJob"> & Parameters<typeof jobResources>[0];
const workers = new WeakMap<Set<string>, { slots: Reservations; scheduler: FairAdmission<JobName> }>();
export function exclusivePending(locks: Set<string>) {
  return workers.get(locks)?.scheduler.draining ?? false;
}

export function createAdmission(repo: AdmissionStores, locks: Set<string>, leaseMs?: number) {
  const slots = workers.get(locks)?.slots ?? new Reservations(locks);
  const scheduler = new FairAdmission(JOB_TYPES);
  workers.set(locks, { slots, scheduler });
  return () => {
    if (locks.has("*")) return null;
    const due = repo.operations.dueJobs();
    const next = scheduler.next(kind => due.has(kind) ? attemptJob(repo, kind, slots, leaseMs) : null);
    if (!next) return null;
    const { claim, reservation } = next.claim;
    return { kind: next.kind, claim, jobId: reservation.id, release: slots.hold(reservation) };
  };
}

export function claimJob(repo: AdmissionStores, kind: import("../app-types").JobRow["type"], leaseMs?: number, local = new Set<string>()) {
  if (!isOperationJob(kind)) throw Error("Retired operation");
  const result = attemptJob(repo, kind, workers.get(local)?.slots ?? new Reservations(local), leaseMs);
  return result && result !== "drain" ? result.claim : null;
}

function attemptJob(repo: AdmissionStores, kind: JobName, slots: Reservations, leaseMs = 90_000) {
  const { pool, concurrency } = jobPolicy[kind];
  return repo.operations.claimJob(kind, { concurrency, leaseMs }, busy => {
    const admit = slots.window(pool ?? kind, concurrency, busy, id => {
      const job = repo.getJob(id);
      if (!job || !isOperationJob(job.type)) throw new Error("Missing running operation job");
      const { keys } = jobResources(repo, job);
      return { id, pool: jobPolicy[job.type].pool ?? job.type, keys };
    }, () => {
      const metrics = repo.operations.get(metricsId);
      return metrics?.status === "running" && metrics.due_ms > Date.now();
    });
    if (!admit) return null;
    return id => {
      const job = repo.getJob(id);
      if (!job || job.type !== kind) return null;
      const { keys, blocked } = jobResources(repo, job);
      if ((!keys.length && jobPolicy[kind].resource !== "none") || blocked?.()) return null;
      return admit(id, keys);
    };
  });
}
