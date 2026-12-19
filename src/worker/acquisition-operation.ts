import { drive, fulfill, type Program, type Unit } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import type { Transition } from "../db/operations";
import { jobPolicy, type MachineJob } from "../job-types";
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
  settlement?(scope: Scope): RegistrationCheck;
  prepare(scope: Scope, waits: AcquisitionWaits): {
    load(): Promise<Unit<Outcome> | {result: () => Transition} | null>;
    complete?(): Outcome;
  };
};

export function acquisitionPlan({prepare,...policy}: AcquisitionAdapter) {
  return {
    ...policy,
    plan(scope:Scope, waits:AcquisitionWaits): Program<Outcome> {
      const {transferWait,publicationWait,deferProvider} = waits;
      const {load,complete} = prepare({
        ...scope,ctx:{...scope.ctx,transferWait,publicationWait,deferProvider},
      },waits);
      return fulfill(load,complete);
    },
  };
}

type Runnable = ReturnType<typeof acquisitionPlan>;

// The claim owns suspension, not the adapter. A withdrawn add has its own
// read-only capability: it must never fall through to selection or registration.
export async function advanceAcquisition(ctx: WorkerContext, claim: JobClaim, kind: MachineJob, adapter: Runnable) {
  if (claim.kind !== kind) throw new Error("Acquisition claim does not match its handler");
  const { failure } = adapter;
  return runJobOperation(ctx.repo,claim,typeof failure === "string" ? failure : error => failure(ctx,claim,error),
    async (repo,job,active) => {
      // Provider cooldown interrupts discovery, not a committed registration.
      // Keep the saved ranking and restart at the job's own entry point.
      const resume = claim.stage === "wait-provider" ? {...claim,stage:jobPolicy[kind].stage} : claim;
      const scope = { ctx:{...ctx,repo,assertOperationActive:active},job,claim:resume,active };
      if (claim.stage === "settle-add") {
        if (!adapter.settlement) throw new Error("Unsupported registration settlement");
        return reconcileRegistration(repo,adapter.settlement(scope),claim);
      }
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
