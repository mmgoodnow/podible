import type { Database } from "bun:sqlite";
import type { JobStore } from "../db/job-store";
import { FairAdmission, Reservations } from "@podible/operations/admission";
import { metricsId } from "../db/operations";
import { operations } from "../runtime/persistence/jobs";
import { bookReleases } from "../runtime/persistence/books";
import { movies, tv } from "../runtime/persistence/video";
import { crossSeed } from "../runtime/persistence/transfers";
import { JOB_TYPES, isOperationJob, jobPolicy, type JobName } from "../job-types";
import { jobResources } from "./locks";
import { workerJobs } from "./job-connection";

// The dispatcher and the independent observation timer share a worker's
// lock set. Rotation is dispatcher-local; actual I/O survives a handoff.
const reservations = new WeakMap<object, { owner: JobStore; started: boolean }>();
const workers = new WeakMap<Set<string>, { slots: Reservations; scheduler: FairAdmission<JobName> }>();
export function exclusivePending(locks: Set<string>) {
  return workers.get(locks)?.scheduler.draining ?? false;
}

export function createAdmission(db: Database, locks: Set<string>, leaseMs?: number) {
  const jobs = workerJobs(db);
  const ops = operations(db);
  const releases = bookReleases(db), films = movies(db), series = tv(db), seeds = crossSeed(db);
  const resources = {
    ownsSeed: jobs.ownsSeed.bind(jobs),
    bookReleases: { get: releases.get.bind(releases) },
    crossSeed: { seedReceipt: seeds.seedReceipt.bind(seeds) },
    movies: { acquisition: films.acquisition.bind(films), publicationAcquisitionId: films.publicationAcquisitionId.bind(films) },
    tv: { acquisition: series.acquisition.bind(series), publicationAcquisitionId: series.publicationAcquisitionId.bind(series) },
  };
  const slots = workers.get(locks)?.slots ?? new Reservations(locks);
  const scheduler = new FairAdmission(JOB_TYPES);
  workers.set(locks, { slots, scheduler });
  function attemptJob(kind: JobName) {
    const { pool, concurrency } = jobPolicy[kind];
    return ops.claimJob(kind, { concurrency, leaseMs: leaseMs ?? 90_000 }, busy => {
      const admit = slots.window(pool ?? kind, concurrency, busy, id => {
        const job = jobs.getJob(id);
        if (!job || !isOperationJob(job.type)) throw new Error("Missing running operation job");
        const { keys } = jobResources(resources, job);
        return { id, pool: jobPolicy[job.type].pool ?? job.type, keys };
      }, () => {
        const metrics = ops.get(metricsId);
        return metrics?.status === "running" && metrics.due_ms > Date.now();
      });
      if (!admit) return null;
      return id => {
        const job = jobs.getJob(id);
        if (!job || job.type !== kind) return null;
        const { keys, blocked } = jobResources(resources, job);
        if ((!keys.length && jobPolicy[kind].resource !== "none") || blocked?.()) return null;
        return admit(id, keys);
      };
    });
  }
  return () => {
    if (locks.has("*")) return null;
    const due = ops.dueJobs();
    const next = scheduler.next(kind => due.has(kind) ? attemptJob(kind) : null);
    if (!next) return null;
    const { claim, reservation } = next.claim;
    const release = slots.hold(reservation);
    const admission = Object.freeze({
      kind: next.kind, claim: Object.freeze(claim), jobId: reservation.id,
      exclusive: reservation.keys.includes("*") && locks.has("*"),
      release() {
        reservations.delete(admission);
        release();
      },
    });
    reservations.set(admission, { owner: jobs, started: false });
    return admission;
  };
}

export type Admission = NonNullable<ReturnType<ReturnType<typeof createAdmission>>>;

// A copied claim (even a live one) is not a worker reservation. Do not
// accept a second execution, a different source, or an already released slot.
export function consumeAdmission(owner: JobStore, admission: Admission) {
  const reservation = reservations.get(admission);
  if (!reservation || reservation.owner !== owner || reservation.started)
    throw new Error("Missing worker admission");
  reservation.started = true;
  return () => reservations.get(admission) === reservation;
}
