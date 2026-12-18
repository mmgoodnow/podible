import { drive, fulfill, type Program, type Unit } from "@podible/engine/acquisition";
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

type Outcome = "done" | "cancelled-by-recovery" | Transition | (() => Transition);

export type AcquisitionAdapter = {
  failure: string | ((ctx: WorkerContext, claim: JobClaim, error: unknown) => string);
  recoverySource?(scope:Scope, ranking:string): {
    writer:number;
    pending(checkpoint:string):boolean;
  };
  settlement?(scope: Scope): RegistrationCheck;
  prepare(scope: Scope, waits: AcquisitionWaits): {
    load(): Promise<Unit<Outcome> | {result: () => Transition} | null>;
    complete?(): Outcome;
    failed?(error:unknown): Outcome;
  };
};

export function acquisitionPlan({prepare,...policy}: AcquisitionAdapter) {
  return {
    ...policy,
    plan(scope:Scope, waits:AcquisitionWaits): Program<Outcome> {
      const {transferWait,publicationWait,deferProvider} = waits;
      const {load,complete,failed} = prepare({
        ...scope,ctx:{...scope.ctx,transferWait,publicationWait,deferProvider},
      },waits);
      return fulfill(load,complete,failed);
    },
  };
}

type Runnable = ReturnType<typeof acquisitionPlan>;

// A part may fail before its coordinator has settled another client add.
// Only the original writer can reconcile that effect. Once a successor
// checkpoints its own work it must settle its own effects first.
function waitForOwner(scope:Scope, adapter: Runnable): Transition | undefined {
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
export async function advanceAcquisition(ctx: WorkerContext, claim: JobClaim, kind: MachineJob, adapter: Runnable) {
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
