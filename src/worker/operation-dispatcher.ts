import type { JobStore } from "../db/job-store";
import { withAgentUsageAccounting } from "../agent-usage";
import { validateStallMs } from "../runtime/execution-effects";
import { isExecutionInterruption } from "../runtime/execution-control";
import { runCopyDispatch } from "../media/reuse-dispatch";
import { jobPolicy } from "../job-types";
import { createAdmission } from "./operation-admission";
import { runJobOperation } from "./invoker";
import { periodicPrefix } from "./periodic";

type Options = Parameters<typeof runJobOperation>[2] & { leaseMs?: number };

// The scheduler is the only owner of the claim loop and independent copy
// clock. Neither is available to the selected operation.
export function operationDispatcher(host: Parameters<typeof runJobOperation>[0] & {
  repo: Pick<JobStore, "jobDedupeKey" | "latestJobByDedupePrefix">
    & Parameters<typeof withAgentUsageAccounting>[0] & Parameters<typeof runCopyDispatch>[0];
  activeLocks?: Set<string>;
  shouldStop?(): boolean;
}, options: Options = {}) {
  if ("processJob" in options) throw new Error("Cannot replace worker dispatch");
  if (options.stallMs !== undefined) validateStallMs(options.stallMs);
  const locks = host.activeLocks ??= new Set();
  const nextJob = createAdmission(host.repo, locks, options.leaseMs);
  return async () => {
    if (host.shouldStop?.()) return false;
    const admitted = nextJob();
    if (!admitted) return false;
    const { kind, claim, jobId, release } = admitted;
    const copies = new Set<string>();
    try {
      if (jobPolicy[kind].periodic && !claim.failures && !claim.state_json && !host.repo.jobExecutionGeneration(jobId)) {
        const job = host.repo.getJob(jobId)!;
        const prefix = periodicPrefix({ ...job, dedupe_key: host.repo.jobDedupeKey(jobId) });
        const latest = prefix && host.repo.latestJobByDedupePrefix(kind, prefix);
        if (latest && latest.id > jobId && (latest.status === "queued" || latest.status === "succeeded")) {
          host.repo.operations.advance(claim, () => ({ to: "done" }));
          return true;
        }
      }
      // A model response is billable even if the job loses its lease mid-call.
      await withAgentUsageAccounting(host.repo, () => runJobOperation(host, admitted, options, copies));
    } catch (error) {
      // Approved copies survive ordinary publication failures. After lease
      // loss only the independent clock may pick up a committed approval.
      if (isExecutionInterruption(error)) copies.clear();
      throw error;
    } finally {
      release();
      for (const id of copies) {
        try { runCopyDispatch(host.repo, id, host.itemServices); }
        catch { host.onLog?.("[operations] Copy check deferred to independent clock"); }
      }
      host.onAcquisitionChange?.();
    }
    return true;
  };
}
