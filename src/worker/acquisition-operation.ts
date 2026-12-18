import { drive, type Program } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import type { Transition } from "../db/operations";
import type { MachineJob } from "../job-types";
import type { WorkerContext } from "./context";
import { notifyJobFailure } from "./failure";
import { runJobOperation, type JobClaim } from "./job-operation";
import { reconcileRegistration, type RegistrationCheck } from "./settle-add";
import { acquisitionTurn, type AcquisitionWaits } from "./transfer-wait";

type Scope = {
  ctx: WorkerContext;
  job: JobRow;
  claim: JobClaim;
  active(): void;
};

export type AcquisitionAdapter = {
  failure: string | ((ctx: WorkerContext, claim: JobClaim, error: unknown) => string);
  recoverySource?(scope:Scope, ranking:string): {
    writer:number;
    pending(checkpoint:string):boolean;
  };
  settlement?(scope: Scope): RegistrationCheck;
  plan(scope: Scope, waits: AcquisitionWaits): Program<"done" | "cancelled-by-recovery" | Transition | (() => Transition)>;
};

// A part may fail before its coordinator has settled another client add.
// Only the original writer can reconcile that effect. Once a successor
// checkpoints its own work it must settle its own effects first.
function waitForOwner(scope:Scope, adapter:AcquisitionAdapter): Transition | undefined {
  const {ctx:{repo},claim,job} = scope;
  if (claim.state_json !== null) return;
  const owner = repo.recoveries.successor(job.id);
  if (!owner) return;
  const source = adapter.recoverySource?.(scope,owner.ranking);
  if (!source || (owner.coordinator !== null && source.writer !== owner.coordinator))
    throw new Error("Registration owner changed");
  const link = repo.getJobExecution(source.writer);
  const parent = link && repo.operations.get(link.run_id);
  if (!parent || parent.kind !== claim.kind || parent.id === claim.id)
    throw new Error("Missing registration owner");
  if (parent.state_json === null || !source.pending(parent.state_json)) return;
  if (!["ready","running","waiting"].includes(parent.status))
    throw new Error("Unresolved registration requires retry");
  return {to:"waiting",stage:claim.stage,deadline:Date.now()+5000};
}

// The claim owns suspension, not the adapter. A withdrawn add has its own
// read-only capability: it must never fall through to selection or registration.
export async function advanceAcquisition(ctx: WorkerContext, claim: JobClaim, kind: MachineJob, adapter: AcquisitionAdapter) {
  if (claim.kind !== kind) throw new Error("Acquisition claim does not match its handler");
  const { failure } = adapter;
  return runJobOperation(ctx.repo,claim,typeof failure === "string" ? failure : error => failure(ctx,claim,error),
    async (repo,job,active) => {
      const scope = { ctx:{...ctx,repo,assertOperationActive:active},job,claim,active };
      if (claim.stage === "settle-add") {
        if (!adapter.settlement) throw new Error("Unsupported registration settlement");
        return reconcileRegistration(repo,adapter.settlement(scope),claim);
      }
      const pending = waitForOwner(scope,adapter);
      if (pending) return pending;
      const turn = await acquisitionTurn(repo.operations,claim,waits => drive(adapter.plan(scope,waits)));
      if (turn.parked) return turn.next;
      if (turn.result === "cancelled-by-recovery") {
        if (ctx.repo.operations.get(claim.id)?.status !== "cancelled")
          throw new Error("Recovery did not commit cancellation");
        return "parked";
      }
      return turn.result === "done" ? {to:"done"} : turn.result;
    }, (job,code) => notifyJobFailure(ctx,job,code));
}
