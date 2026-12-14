import { operationFailure } from "../job-outcome";
import { isJobStage } from "../job-types";
import { withExecutionEffects } from "../runtime/execution-effects";
import type { BooksRepo } from "../repo";
import type { JobRow } from "../app-types";
import { jobOperationInput, operationId } from "../db/operation-jobs";
import type { Claim, Transition } from "../db/operations";
import { LostLease } from "../runtime/lease";

type Handler = (scoped: BooksRepo, job: JobRow, active: () => void) =>
  Promise<Transition | "parked" | (() => Transition)>;

export async function runJobOperation(repo: BooksRepo, claim: Claim, reason: string | ((error: unknown) => string), run: Handler,
  onFailed?: (job: JobRow, code: string) => Promise<void>) {
  const { jobId, generation } = jobOperationInput.parse(JSON.parse(claim.input_json));
  const ops = repo.operations;
  if (claim.id !== operationId(claim.kind, jobId, generation)) throw new Error("Invalid operation job link");
  const controller = new AbortController();
  const lost = new LostLease("Operation lost exclusive ownership");
  function active() {
    const current = ops.get(claim.id);
    const link = repo.getJobExecution(jobId);
    if (controller.signal.aborted || !current || current.lease !== claim.lease || current.due_ms <= Date.now() ||
        repo.jobExecutionGeneration(jobId) !== generation || link?.run_id !== claim.id || link.owner_token !== null || repo.hasJobCommand(jobId))
      throw lost;
  }
  active();
  const job = repo.getJob(jobId);
  if (!job || job.type !== claim.kind || !["queued", "running"].includes(job.status))
    throw new Error("Job is not runnable");
  const leaseMs = claim.due_ms - claim.updated_ms;
  const renewMs = Math.max(1, Math.floor(leaseMs / 3));
  let renewAt = claim.updated_ms + renewMs;
  const timer = setInterval(() => {
    try {
      active();
      if (Date.now() < renewAt) return;
      if (!ops.renew(claim, leaseMs)) throw lost;
      renewAt = Date.now() + renewMs;
    } catch {
      clearInterval(timer);
      controller.abort(lost);
    }
  }, Math.min(2000, renewMs));
  try {
    if (!isJobStage(claim.kind, claim.stage)) throw new Error("Invalid operation stage");
    // Signal cooperative I/O, but keep the dispatcher's resource locks until it exits.
    const next = await withExecutionEffects({ jobId, runId: claim.id, stepName: claim.stage, signal: controller.signal },
      () => run(repo.forExecution(active), job, active));
    if (next !== "parked") ops.advance(claim, () => {
      active();
      return typeof next === "function" ? next() : next;
    });
  } catch (error) {
    if (controller.signal.aborted) throw lost;
    if (error instanceof LostLease) throw error;
    const code = typeof reason === "string" ? operationFailure(error, reason) : reason(error);
    const status = ops.advance(claim, () => {
      active();
      return { to: "retry", at: Date.now() + Math.min(300_000, 5000 * 2 ** claim.failures),
        reason: code, limit: job.max_attempts };
    });
    if (status === "failed" && onFailed) {
      clearInterval(timer);
      // Notifications are best effort and cannot replace the original failure.
      try { await onFailed(job, code); } catch {}
    }
    throw error;
  } finally {
    clearInterval(timer);
  }
}
