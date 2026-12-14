import { jobOperationInput, operationId } from "../db/operation-jobs";
import type { Claim } from "../db/operations";
import { acquireMovie } from "../movies/acquisition";
import type { MovieServices } from "../movies/operations";
import { LostLease } from "../runtime/lease";
import type { WorkerContext } from "./context";
import { withTransferWait } from "./transfer-wait";

type MovieContext = Pick<WorkerContext, "repo" | "getSettings" | "downloadNetworkAvailable" | "onAcquisitionChange">;

export async function advanceMovie(ctx: MovieContext, claim: Claim, services: MovieServices) {
  const { jobId, generation } = jobOperationInput.parse(JSON.parse(claim.input_json));
  const { repo } = ctx, ops = repo.operations;
  if (claim.kind !== "movie_acquire" || claim.id !== operationId(claim.kind, jobId, generation) ||
      !["acquire", "wait-provider", "observe-transfer"].includes(claim.stage))
    throw new Error("Invalid movie operation");
  let lost = false;
  function active() {
    const current = ops.get(claim.id);
    const link = repo.getJobExecution(jobId);
    if (lost || !current || current.lease !== claim.lease || current.due_ms <= Date.now() ||
        repo.jobExecutionGeneration(jobId) !== generation || link?.run_id !== claim.id || link.owner_token !== null || repo.hasJobCommand(jobId))
      throw new LostLease("Movie operation lost exclusive ownership");
  }
  active();
  const job = repo.getJob(jobId);
  if (!job || job.type !== claim.kind || !["queued", "running"].includes(job.status))
    throw new Error("Movie job is not runnable");
  const deferred = new Error("Provider deferred");
  const leaseMs = claim.due_ms - claim.updated_ms;
  const timer = setInterval(() => {
    try {
      active();
      if (!ops.renew(claim, leaseMs)) lost = true;
    } catch { lost = true; }
  }, Math.max(1, Math.floor(leaseMs / 3)));
  try {
    const outcome = await withTransferWait(ops, claim, transferWait => acquireMovie({
      repo: repo.forExecution(active), getSettings: ctx.getSettings, movieServices: services, transferWait,
      onAcquisitionChange: ctx.onAcquisitionChange, downloadNetworkAvailable: ctx.downloadNetworkAvailable,
      assertOperationActive: active,
      deferProvider(delay) {
        ops.advance(claim, () => {
          active();
          return { to: "waiting", stage: "wait-provider", deadline: Date.now() + delay };
        });
        throw deferred;
      },
    }, job, services));
    if (!outcome.parked) ops.advance(claim, () => {
      active();
      return { to: "done" };
    });
  } catch (error) {
    if (error === deferred) return;
    if (!(error instanceof LostLease)) ops.advance(claim, () => {
      active();
      return { to: "retry", at: Date.now() + Math.min(300_000, 5000 * 2 ** claim.failures),
        reason: "movie-acquisition-failed", limit: job.max_attempts };
    });
    throw error;
  } finally {
    clearInterval(timer);
  }
}
