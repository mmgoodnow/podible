import { operationFailure } from "../job-outcome";
import { publicationCursor, verificationStage } from "@podible/application/publication-cursor";
import { DestinationPending, PublicationDemandChanged } from "@podible/engine/activation";
import { isJobStage, isMachineJob, type JobName } from "../job-types";
import { currentEffects, StepDeadlineError } from "../runtime/execution-effects";
import type { JobRow } from "../app-types";
import type { Database } from "bun:sqlite";
import type { Claim, Transition } from "../db/operations";
import { operations } from "../runtime/persistence/jobs";
import { workerJobs } from "./job-connection";
import type { Admission } from "./operation-admission";
import { consumeAdmission } from "./operation-admission";
import { ReuseStepFailure } from "../media/reuse-failure";
import { jobOperationInput, operationId } from "../db/operation-jobs";
import { LostLease } from "../runtime/lease";
import { storagePressure } from "../media/download-capacity";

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

export function holdJobLease(db: Database, admission: Admission) {
  const jobs = workerJobs(db);
  const reserved = consumeAdmission(jobs, admission);
  const { claim, kind } = admission;
  const { jobId, generation } = jobOperationInput.parse(JSON.parse(claim.input_json));
  const ops = operations(db);
  if (claim.kind !== kind || admission.jobId !== jobId || claim.id !== operationId(kind, jobId, generation))
    throw new Error("Invalid operation job link");
  const {assertOwned,signal,stop:release} = holdOperation(ops,claim,()=>{
    const link = jobs.getJobExecution(jobId);
    return reserved() && jobs.jobExecutionGeneration(jobId) === generation &&
      link?.run_id === claim.id && link.owner_token === null;
  });
  const job = jobs.getJob(jobId);
  try {
    assertOwned();
    const current = ops.get(claim.id)!;
    if (current.stage !== claim.stage || current.state_json !== claim.state_json || !isJobStage(kind, claim.stage))
      throw new Error("Invalid operation stage");
    if (!job || job.type !== claim.kind || !["queued", "running"].includes(job.status))
      throw new Error("Job is not runnable");
  } catch (error) { release(); throw error; }

  function finish(next: Transition | "parked" | (() => Transition)) {
    if (next === "parked") return;
    ops.advance(claim, () => {
      assertOwned();
      return typeof next === "function" ? next() : next;
    });
  }

  function fail(error: unknown) {
    if (signal.aborted) throw signal.reason;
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
    release();
  }
  return { job, generation, signal, assertOwned, finish, fail, stop };
}

// Claims on acquisitions and background jobs share the same renewal and
// expiry fence. A heartbeat never counts as progress on a stalled effect.
export function holdOperation(ops: ReturnType<typeof operations>, claim: Claim, valid: () => boolean) {
  const controller = new AbortController();
  const lost = new LostLease("Operation lost exclusive ownership");
  function assertOwned() {
    const current = ops.get(claim.id);
    if (controller.signal.aborted || current?.status !== "running" || current.lease !== claim.lease ||
        current.kind !== claim.kind || current.input_json !== claim.input_json || current.due_ms <= Date.now() || !valid())
      throw lost;
  }
  assertOwned();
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

  return {assertOwned, signal: controller.signal, stop() { clearInterval(timer); }};
}
