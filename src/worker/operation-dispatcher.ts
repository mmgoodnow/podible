import { withAgentUsageAccounting } from "../agent-usage";
import { validateStallMs } from "../runtime/execution-effects";
import { isExecutionInterruption } from "../runtime/execution-control";
import { settings } from "../runtime/persistence/accounts";
import { operations } from "../runtime/persistence/jobs";
import { bindCopyDispatch } from "./copy-clock";
import { workerJobs } from "./job-connection";
import { jobPolicy } from "../job-types";
import { createAdmission } from "./operation-admission";
import { bindJobRunner, type WorkerStartup } from "./invoker";
import { periodicPrefix } from "./periodic";

type Options = Parameters<typeof bindJobRunner>[1] & { leaseMs?: number };

// The scheduler is the only owner of the claim loop and independent copy
// clock. Neither is available to the selected operation.
export function operationDispatcher(host: WorkerStartup, options: Options = {}) {
  if ("processJob" in options) throw new Error("Cannot replace worker dispatch");
  if (options.stallMs !== undefined) validateStallMs(options.stallMs);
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
  const runJobOperation = bindJobRunner(host, options);
  const dispatchCopy = bindCopyDispatch(db, host.itemServices);
  const nextJob = createAdmission(db, locks, options.leaseMs);
  return async () => {
    if (shouldStop?.()) return false;
    const admitted = nextJob();
    if (!admitted) return false;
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
