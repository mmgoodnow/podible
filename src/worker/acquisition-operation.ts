import type { JobRow } from "../app-types";
import type { Transition } from "../db/operations";
import type { MachineJob } from "../job-types";
import type { WorkerContext } from "./context";
import { notifyJobFailure } from "./failure";
import { runJobOperation, type JobClaim } from "./job-operation";
import { settleRegistration, type RegistrationCheck } from "./settle-add";
import { acquisitionTurn, type AcquisitionWaits } from "./transfer-wait";

type Scope = {
  ctx: WorkerContext;
  job: JobRow;
  claim: JobClaim;
  active(): void;
};

export type AcquisitionAdapter = {
  failure: string | ((ctx: WorkerContext, claim: JobClaim, error: unknown) => string);
  settlement?(scope: Scope): RegistrationCheck;
  run(scope: Scope, waits: AcquisitionWaits): Promise<"done" | "cancelled-by-recovery" | Transition | (() => Transition)>;
};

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
        return settleRegistration(repo,claim,adapter.settlement(scope));
      }
      const turn = await acquisitionTurn(repo.operations,claim,waits => adapter.run(scope,waits));
      if (turn.parked) return turn.next;
      if (turn.result === "cancelled-by-recovery") {
        if (ctx.repo.operations.get(claim.id)?.status !== "cancelled")
          throw new Error("Recovery did not commit cancellation");
        return "parked";
      }
      return turn.result === "done" ? {to:"done"} : turn.result;
    }, (job,code) => notifyJobFailure(ctx,job,code));
}
