import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import type { Schedule, Scheduler } from "@podible/operations/scheduler";
import type { Claim } from "@podible/operations/store";
import type { JobStore } from "../db/job-store";
import { metricsWork } from "../db/operation-jobs";
import { operations } from "../runtime/persistence/jobs";
import { dueHint, operationSnapshot } from "../db/operation-schedule";
import { foregroundOwners, lifecycleKinds, lifecycleRegistration, type Work } from "../runtime/persistence/lifecycle-operations";
import { bookReleases } from "../runtime/persistence/books";
import { movies, tv } from "../runtime/persistence/video";
import { JOB_TYPES, isOperationJob, jobPolicy, type JobName } from "../job-types";
import { jobResources } from "./locks";
import { workerJobs } from "./job-connection";

type Binding = { kind: JobName; jobId: number } | { work: Work } | { observation: true };
type Slot = { claim: Claim; release(): void };
export type Admission = Slot & { kind: JobName; jobId: number; exclusive: boolean };
export type LifecycleAdmission = Slot & { work: Work; yieldToReady(): boolean };
type Capability = "worker" | "observation";

const priorities = { arrival: 3, assigned: 2, normal: 1, background: 0 };
const maxBypasses = 16;

const reservations = new WeakMap<object, { owner: JobStore; started: boolean }>();
const workers = new WeakMap<Set<string>, Scheduler<Binding>>();
export function exclusivePending(locks: Set<string>) {
  return locks.has("*") || !!workers.get(locks)?.draining;
}

// Capabilities restrict which due rows a caller may run. They never hide
// another owner's live reservation. Resolve expensive resources lazily under
// the writer lock, only for active and otherwise dispatchable rows.
function admission(db: Database, families: readonly FamilyIdentity[], locks: Set<string>,
  capability: Capability, leaseMs?: number) {
  const jobs = workerJobs(db);
  const releases = bookReleases(db), films = movies(db), series = tv(db);
  const resources = {
    bookReleases: { get: releases.get.bind(releases) },
    movies: { acquisition: films.acquisition.bind(films), publicationAcquisitionId: films.publicationAcquisitionId.bind(films) },
    tv: { acquisition: series.acquisition.bind(series), publicationAcquisitionId: series.publicationAcquisitionId.bind(series) },
  };
  function project(now: number) {
    const result: Schedule<Binding>[] = [];
    const snapshot = operationSnapshot(db, now);
    const foreground = capability === "worker" ? foregroundOwners(db, snapshot, now) : new Set<string>();
    for (const row of snapshot) {
      const due = row.due_ms <= now;
      const base = { id: row.id, running: row.status === "running", dueAt: row.due_ms };
      if (row.job_id !== null) {
        if (due && (capability === "observation" || row.owner_token !== null)) continue;
        const kind = row.kind, jobId = row.job_id;
        if (!isOperationJob(kind)) throw Error("Unsupported operation");
        const policy = jobPolicy[kind];
        result.push({
          ...base, lane: JOB_TYPES.indexOf(kind), leaseMs: leaseMs ?? 90_000,
          priority: priorities[policy.priority],
          limits: [{ key: policy.pool ?? kind, max: policy.concurrency }],
          binding: { kind, jobId },
          get resources() {
            const job = jobs.getJob(jobId);
            if (!job || job.type !== kind) throw Error("Missing operation job");
            const { keys, blocked } = jobResources(resources, job);
            if (due && ((!keys.length && policy.resource !== "none") || blocked?.())) return null;
            return ["job:" + jobId, ...keys];
          },
        });
      } else if (row.kind === metricsWork.kind) {
        if (due && capability !== "observation") continue;
        if (!metricsWork.accepts(row)) throw Error("Invalid observation operation");
        result.push({ ...base, lane: JOB_TYPES.length, leaseMs: metricsWork.leaseMs,
          priority: priorities.background, limits: [{ key: metricsWork.kind, max: metricsWork.concurrency }],
          resources: [], binding: { observation: true } });
      } else {
        if (due && capability !== "worker") continue;
        const entry = lifecycleRegistration(db, families, row, foreground);
        if (!entry) continue;
        result.push({
          ...base, leaseMs: leaseMs ?? entry.policy.leaseMs,
          lane: JOB_TYPES.length + (entry.foreground ? 1 : entry.reuse ? 2 : 3),
          priority: entry.foreground ? priorities.assigned : entry.reuse ? priorities.background : priorities.normal,
          limits: [{ key: entry.policy.kind, max: entry.policy.concurrency }],
          get resources() { return entry.resources; },
          get binding() { return { work: entry.work }; },
        });
      }
    }
    return result;
  }
  const kinds = capability === "worker" ? [...JOB_TYPES, ...lifecycleKinds] : [metricsWork.kind];
  const scheduler = operations(db).scheduler(project, locks, maxBypasses);
  if (capability !== "observation") workers.set(locks, scheduler);
  return () => {
    if (!scheduler.draining && !dueHint(db, kinds, Date.now())) return null;
    const admitted = scheduler.claim();
    if (!admitted) return null;
    const { binding, claim, release, yieldToReady } = admitted;
    if ("work" in binding) return { ...binding, claim, release, yieldToReady };
    if ("observation" in binding) return { ...binding, claim, release };
    const ticket = Object.freeze({
      ...binding, claim: Object.freeze(claim), exclusive: locks.has("*"),
      release() {
        reservations.delete(ticket);
        release();
      },
    });
    reservations.set(ticket, { owner: jobs, started: false });
    return ticket;
  };
}

export function createWorkerAdmission(db: Database, families: readonly FamilyIdentity[], locks: Set<string>, leaseMs?: number) {
  const poll = admission(db, families, locks, "worker", leaseMs);
  return (): Admission | LifecycleAdmission | null => {
    const next = poll();
    if (next && "observation" in next) throw Error("Unexpected observation");
    return next;
  };
}

export function claimObservation(db: Database, locks: Set<string>): Slot | null {
  const next = admission(db, [], locks, "observation")();
  if (next && !("observation" in next)) throw Error("Unexpected worker operation");
  return next;
}

// A copied claim (even a live one) is not a worker reservation. Do not
// accept a second execution, a different source, or an already released slot.
export function consumeAdmission(owner: JobStore, admission: Admission) {
  const reservation = reservations.get(admission);
  if (!reservation || reservation.owner !== owner || reservation.started)
    throw new Error("Missing worker admission");
  reservation.started = true;
  return () => reservations.get(admission) === reservation;
}
