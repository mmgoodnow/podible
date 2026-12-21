import { operationFailure } from "../job-outcome";
import { publicationCursor, verificationStage } from "@podible/application/publication-cursor";
import { DestinationPending, PublicationDemandChanged } from "@podible/engine/activation";
import { isJobStage, isMachineJob, type JobName } from "../job-types";
import { currentEffects, StepDeadlineError } from "../runtime/execution-effects";
import type { JobRow } from "../app-types";
import type { JobStore } from "../db/job-store";
import type { OperationStore, Transition } from "../db/operations";
import type { Admission } from "./operation-admission";
import { consumeAdmission } from "./operation-admission";
import { ReuseStepFailure } from "../media/reuse-failure";
import { jobOperationInput, operationId } from "../db/operation-jobs";
import { LostLease } from "../runtime/lease";
import { storagePressure } from "../media/download-capacity";

type Owner = Pick<JobStore, "getJob" | "getJobExecution" | "jobExecutionGeneration">
  & Parameters<typeof consumeAdmission>[0] & {
    operations: Pick<OperationStore, "get" | "renew" | "advance">;
  };

function failureCode(kind: JobName, error: unknown) {
  if (error instanceof StepDeadlineError) return "operation-stalled";
  if (!isMachineJob(kind)) return operationFailure(error, kind + "-failed");
  if (kind === "torrent_reuse") return error instanceof ReuseStepFailure ? error.code : "seed-failed";
  return operationFailure(error, {
    item_lifecycle: "item-lifecycle-failed",
    movie_acquire: "movie-acquisition-failed",
    tv_acquire: "tv-acquisition-failed",
    acquire: "book-acquisition-failed",
    import: "import-failed",
    chapter_analysis: "chapter-analysis-failed",
    torrent_reuse_backfill: "backfill-failed",
  }[kind]);
}

// Only a fully validated lease can open a family selector. Do not let
// an admission alone, a copied job, or a previous turn authorize a call.
const selections = new WeakMap<Admission, { job: JobRow; check(): void }>();
export function consumeSelection(admission: Admission, kind: JobName, job: JobRow) {
  const selection = selections.get(admission);
  const effects = currentEffects();
  if (!selection || !selections.delete(admission) || admission.kind !== kind || selection.job !== job ||
      effects?.jobId !== admission.jobId || effects.runId !== admission.claim.id || effects.stepName !== admission.claim.stage)
    throw new Error("Missing worker selection");
  selection.check();
  effects.check();
}

export function holdJobLease(repo: Owner, admission: Admission) {
  const reserved = consumeAdmission(repo, admission);
  const { claim, kind } = admission;
  const { jobId, generation } = jobOperationInput.parse(JSON.parse(claim.input_json));
  const ops = repo.operations;
  if (claim.kind !== kind || admission.jobId !== jobId || claim.id !== operationId(kind, jobId, generation))
    throw new Error("Invalid operation job link");
  const controller = new AbortController();
  const lost = new LostLease("Operation lost exclusive ownership");
  // Renewal and the final retry must not count as progress or depend on the
  // handler's signal: an aborted writer can still be performing external I/O.
  function assertOwned() {
    const current = ops.get(claim.id);
    const link = repo.getJobExecution(jobId);
    if (!reserved() || controller.signal.aborted || current?.status !== "running" ||
        current.kind !== kind || current.input_json !== claim.input_json || current.lease !== claim.lease || current.due_ms <= Date.now() ||
        repo.jobExecutionGeneration(jobId) !== generation || link?.run_id !== claim.id || link.owner_token !== null)
      throw lost;
  }
  assertOwned();
  const current = ops.get(claim.id)!;
  if (current.stage !== claim.stage || current.state_json !== claim.state_json || !isJobStage(kind, claim.stage))
    throw new Error("Invalid operation stage");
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

  function finish(next: Transition | "parked" | (() => Transition)) {
    if (next === "parked") return;
    ops.advance(claim, () => {
      assertOwned();
      return typeof next === "function" ? next() : next;
    });
  }

  function fail(error: unknown) {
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
      return { deferred: true } as const;
    }
    const code = failureCode(kind, error);
    const status = ops.advance(claim, () => {
      assertOwned();
      return { to: "retry", at: Date.now() + Math.min(300_000, 5000 * 2 ** claim.failures),
        reason: code, limit: job!.max_attempts };
    });
    return { deferred: false, failed: status === "failed", code } as const;
  }

  selections.set(admission, { job, check: assertOwned });
  function stop() {
    selections.delete(admission);
    clearInterval(timer);
  }
  return { job, generation, signal: controller.signal, assertOwned, finish, fail, stop };
}
