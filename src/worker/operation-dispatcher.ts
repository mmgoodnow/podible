import { withAgentUsageAccounting } from "../agent-usage";
import { currentEffects, defaultStallMs, StepDeadlineError, validateStallMs, withExecutionEffects } from "../runtime/execution-effects";
import { isExecutionInterruption } from "../runtime/execution-control";
import { settings } from "../runtime/persistence/accounts";
import { acquisitionQueue } from "../runtime/persistence/acquisition-queue";
import { operations } from "../runtime/persistence/jobs";
import { DestinationPending, PublicationDemandChanged } from "@podible/engine/activation";
import { underPressure } from "@podible/engine/retention";
import { familyIdentity } from "@podible/application/formats";
import { workerRegistrations } from "../runtime/family-host";
import { lifecycleIdentities } from "../runtime/lifecycle-catalog";
import { operationFailure } from "../job-outcome";
import { storagePressure } from "../media/download-capacity";
import { LostLease } from "../runtime/lease";
import { holdOperation } from "./job-operation";
import { dispatchLifecycle } from "./bindings/lifecycle";
import { bindCopyDispatch } from "./copy-clock";
import { workerJobs } from "./job-connection";
import { jobPolicy } from "../job-types";
import { createAdmission, exclusivePending } from "./operation-admission";
import { bindJobRunner, type WorkerStartup } from "./invoker";
import { periodicPrefix } from "./periodic";

type Options = Parameters<typeof bindJobRunner>[1] & { leaseMs?: number };

// The scheduler is the only owner of the claim loop and independent copy
// clock. Neither is available to the selected operation.
export function operationDispatcher(host: WorkerStartup, options: Options = {}) {
  if ("processJob" in options) throw new Error("Cannot replace worker dispatch");
  if (options.stallMs !== undefined) validateStallMs(options.stallMs);
  const runJobOperation = bindJobRunner(host, options);
  const locks = host.activeLocks ??= new Set();
  const { db, onLog, shouldStop, onAcquisitionChange } = host;
  const jobs = workerJobs(db);
  const ops = operations(db);
  const config = settings(db);
  const accounting = {
    transaction: jobs.transaction.bind(jobs),
    getJsonState: config.getJsonState.bind(config),
    setJsonState: config.setJsonState.bind(config),
  };
  const dispatchCopy = bindCopyDispatch(db, host.itemServices);
  const nextJob = createAdmission(db, locks, options.leaseMs);
  const acquire = bindAcquisitions(host, options, locks);
  let preferAcquisition = false;
  return async () => {
    if (shouldStop?.()) return false;
    if (preferAcquisition && !exclusivePending(locks)) {
      preferAcquisition = false;
      const pending = acquire();
      if (pending) return pending;
    }
    const admitted = nextJob();
    if (!admitted) return !exclusivePending(locks) && (acquire() ?? false);
    preferAcquisition = true;
    const { kind, claim, jobId, release } = admitted;
    const copies = new Set<string>();
    try {
      if (jobPolicy[kind].periodic && !claim.failures && !claim.state_json && !jobs.jobExecutionGeneration(jobId)) {
        const job = jobs.getJob(jobId)!;
        const prefix = periodicPrefix({ ...job, dedupe_key: jobs.jobDedupeKey(jobId) });
        const latest = prefix && jobs.latestJobByDedupePrefix(kind, prefix);
        if (latest && latest.id > jobId && (latest.status === "queued" || latest.status === "succeeded")) {
          ops.advance(claim, () => ({ to: "done" }));
          return true;
        }
      }
      // A model response is billable even if the job loses its lease mid-call.
      await withAgentUsageAccounting(accounting, () => runJobOperation(admitted, copies));
    } catch (error) {
      // Approved copies survive ordinary publication failures. After lease
      // loss only the independent clock may pick up a committed approval.
      if (isExecutionInterruption(error)) copies.clear();
      throw error;
    } finally {
      release();
      for (const id of copies) {
        try { dispatchCopy(id); }
        catch { onLog?.("[operations] Copy check deferred to independent clock"); }
      }
      onAcquisitionChange?.();
    }
    return true;
  };
}

function bindAcquisitions(host: WorkerStartup, options: Options, locks: Set<string>) {
  const {db, lifecycleReaders} = host;
  const families = [...workerRegistrations(host).map(familyIdentity), ...lifecycleIdentities(lifecycleReaders)];
  const queue = acquisitionQueue(db, families, locks, options.leaseMs);
  const ops = operations(db);
  for (const {work,family} of queue.pending()) {
    const reader = lifecycleReaders?.find(r => r.catalog?.family === family.family);
    if (reader?.catalog && !reader.catalog.entries.some(entry => entry.catalog.work === work))
      throw Error("Unsupported pending catalog work");
  }
  return function acquire() {
    const admitted = queue.claim();
    if (!admitted) return;
    const {id, family, claim, release} = admitted;
    let lease: ReturnType<typeof holdOperation>;
    try { lease = holdOperation(ops, claim, () => locks.has(claim.id)); }
    catch (error) { release(); throw error; }
    return run().finally(() => {
      lease.stop();
      release();
      host.onAcquisitionChange?.();
    });

    async function run() {
      try {
        const next = await withExecutionEffects({
          runId:claim.id, stepName:claim.stage, signal:lease.signal, timeoutMs:options.stallMs ?? defaultStallMs,
        }, async () => {
          const effects = currentEffects()!;
          function check() { lease.assertOwned(); effects.check(); }
          const settings = host.getSettings();
          // A storage check may delay a first search, never recovery of an
          // outstanding add. Its receipt must be reconciled at any capacity.
          if (options.observeDisk && settings.retention.minimumFreeBytes > 0 && !queue.started(id)) {
            const root = family.adapter === "book" ? settings.libraryRoot :
              family.adapter === "movie" ? settings.movies.managedRoot :
              family.adapter === "tv" ? settings.tv.managedRoot : undefined;
            if (root) {
              const disk = await options.observeDisk(root);
              check();
              if (disk.state !== "unknown" && underPressure(disk.availableBytes, settings.retention.minimumFreeBytes))
                return {to:"waiting", stage:"run", deadline:Date.now() + 60_000} as const;
            }
          }
          return dispatchLifecycle(db, {
            acquisitionId:id, check, active() { lease.assertOwned(); effects.progress(); },
            transaction:action => queue.transaction(check, action),
          }, settings, {
            movie:host.movieServices?.library, tv:host.tvServices?.library,
            probe:family.adapter === "tv" ? host.tvServices?.probe : host.movieServices?.probe,
          }, family, lifecycleReaders);
        });
        ops.advance(claim, () => {
          lease.assertOwned();
          if (next.to !== "done" && next.to !== "handoff") return next;
          queue.finish(id,next.to === "handoff");
          return {to:"done"};
        });
      } catch (error) {
        if (error instanceof LostLease) throw error;
        const pending = error instanceof DestinationPending || error instanceof PublicationDemandChanged || storagePressure(error);
        ops.advance(claim, () => pending
          ? {to:"waiting",stage:"run",deadline:Date.now() + (storagePressure(error) ? 60_000 : 5_000)}
          : {to:"retry",reason:error instanceof StepDeadlineError ? "operation-stalled" : operationFailure(error,"acquisition-failed"),
            at:Date.now() + Math.min(300_000, 5_000 * 2 ** claim.failures),limit:5});
        if (!pending) throw error;
      }
      return true;
    }
  };
}
