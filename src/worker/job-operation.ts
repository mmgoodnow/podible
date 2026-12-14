import type { BooksRepo } from "../repo";
import type { JobRow } from "../app-types";
import { jobOperationInput, operationId } from "../db/operation-jobs";
import type { Claim, Transition } from "../db/operations";
import { LostLease } from "../runtime/lease";

type Handler = (scoped: BooksRepo, job: JobRow, active: () => void) => Promise<Transition | "parked">;

export async function runJobOperation(repo: BooksRepo, claim: Claim, reason: string | ((error: unknown) => string), run: Handler,
  onFailed?: (job: JobRow, code: string) => Promise<void>) {
  const { jobId, generation } = jobOperationInput.parse(JSON.parse(claim.input_json));
  const ops = repo.operations;
  if (claim.id !== operationId(claim.kind, jobId, generation)) throw new Error("Invalid operation job link");
  let lost = false;
  function active() {
    const current = ops.get(claim.id);
    const link = repo.getJobExecution(jobId);
    if (lost || !current || current.lease !== claim.lease || current.due_ms <= Date.now() ||
        repo.jobExecutionGeneration(jobId) !== generation || link?.run_id !== claim.id || link.owner_token !== null || repo.hasJobCommand(jobId))
      throw new LostLease("Operation lost exclusive ownership");
  }
  active();
  const job = repo.getJob(jobId);
  if (!job || job.type !== claim.kind || !["queued", "running"].includes(job.status))
    throw new Error("Job is not runnable");
  const leaseMs = claim.due_ms - claim.updated_ms;
  const timer = setInterval(() => {
    try {
      active();
      if (!ops.renew(claim, leaseMs)) lost = true;
    } catch { lost = true; }
  }, Math.max(1, Math.floor(leaseMs / 3)));
  try {
    const next = await run(repo.forExecution(active), job, active);
    if (next !== "parked") ops.advance(claim, () => {
      active();
      return next;
    });
  } catch (error) {
    if (error instanceof LostLease) throw error;
    const code = typeof reason === "string" ? reason : reason(error);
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
