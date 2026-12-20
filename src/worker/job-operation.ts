import { operationFailure } from "../job-outcome";
import { publicationCursor, verificationStage } from "@podible/application/publication-cursor";
import { DestinationPending, PublicationDemandChanged } from "@podible/engine/activation";
import { isJobStage } from "../job-types";
import { currentEffects, defaultStallMs, StepDeadlineError, withExecutionEffects } from "../runtime/execution-effects";
import type { Access, Execution } from "../runtime/store-ports";
import type { JobRow } from "../app-types";
import { jobOperationInput, operationId } from "../db/operation-jobs";
import type { Claim, Transition } from "../db/operations";
import { LostLease } from "../runtime/lease";
import { storagePressure } from "../media/download-capacity";

export type JobOwner<T> = Access<"operations" | "getJob" | "getJobExecution" | "jobExecutionGeneration"> & Execution<T>;

type Handler<T> = (scoped: T, job: JobRow, active: () => void) =>
  Promise<Transition | "parked" | (() => Transition)>;

// Dispatch-only policy travels with this claim through the machine adapters.
export type JobClaim = Claim & {
  stallMs?: number;
  preflight?: () => Promise<Transition | undefined>;
};

export async function runJobOperation<T>(repo: JobOwner<T>, claim: JobClaim, reason: string | ((error: unknown) => string), run: Handler<T>,
  onFailed?: (job: JobRow, code: string) => Promise<void>) {
  const { jobId, generation } = jobOperationInput.parse(JSON.parse(claim.input_json));
  const ops = repo.operations;
  if (claim.id !== operationId(claim.kind, jobId, generation)) throw new Error("Invalid operation job link");
  const controller = new AbortController();
  const lost = new LostLease("Operation lost exclusive ownership");
  // Renewal and the final retry must not count as progress or depend on the
  // handler's signal: an aborted writer can still be performing external I/O.
  function assertOwned() {
    const current = ops.get(claim.id);
    const link = repo.getJobExecution(jobId);
    if (controller.signal.aborted || !current || current.lease !== claim.lease || current.due_ms <= Date.now() ||
        repo.jobExecutionGeneration(jobId) !== generation || link?.run_id !== claim.id || link.owner_token !== null)
      throw lost;
  }
  assertOwned();
  const job = repo.getJob(jobId);
  if (!job || job.type !== claim.kind || !["queued", "running"].includes(job.status))
    throw new Error("Job is not runnable");
  const leaseMs = claim.due_ms - claim.updated_ms;
  const renewMs = Math.max(1, Math.floor(leaseMs / 3));
  let renewAt = claim.updated_ms + renewMs;
  const timer = setInterval(() => {
    try {
      assertOwned();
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
    let committing = false;
    const next = await withExecutionEffects({
      jobId, runId: claim.id, stepName: claim.stage, signal: controller.signal, timeoutMs: claim.stallMs ?? defaultStallMs,
    }, async () => {
      const effects = currentEffects()!;
      function guard() {
        assertOwned();
        // Scoped reads are not progress. The synchronous handoff can reuse
        // the scoped repo after the effect exits, still under the lease fence.
        if (!committing) effects.check();
      }
      function active() {
        assertOwned();
        if (!committing) effects.progress();
      }
      if (claim.preflight) {
        const deferred = await claim.preflight();
        active();
        if (deferred) return deferred;
      }
      return run(repo.forExecution(guard), job, active);
    });
    if (next !== "parked") ops.advance(claim, () => {
      assertOwned();
      if (typeof next !== "function") return next;
      committing = true;
      try { return next(); } finally { committing = false; }
    });
  } catch (error) {
    if (controller.signal.aborted) throw lost;
    if (error instanceof LostLease) throw error;
    if (error instanceof PublicationDemandChanged || error instanceof DestinationPending || storagePressure(error)) {
      // A registration may have been pinned since the initial claim. Keep
      // the latest checkpoint so the next turn reconciles that exact add.
      ops.advance(claim, () => {
        assertOwned();
        const current = ops.get(claim.id)!;
        const state = current.state_json === null ? undefined : JSON.parse(current.state_json);
        if (error instanceof PublicationDemandChanged) {
          // Rescan the changed projection without renewing the verification budget.
          if (current.stage === verificationStage) {
            const cursor = publicationCursor.parse(state);
            if (cursor.window) cursor.window.scanAt = 0;
            return { to:"ready",stage:current.stage,state:cursor };
          }
          return { to:"ready",stage:current.stage,state };
        }
        return { to:"waiting",stage:current.stage,state,deadline:Date.now()+(error instanceof DestinationPending ? 5000 : 60_000) };
      });
      return;
    }
    const code = error instanceof StepDeadlineError ? "operation-stalled"
      : typeof reason === "string" ? operationFailure(error, reason) : reason(error);
    const status = ops.advance(claim, () => {
      assertOwned();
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
