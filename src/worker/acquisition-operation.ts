import { drive, fulfill, type AcquisitionPlan, type Program } from "@podible/engine/acquisition";
import { beginRetirementPass } from "@podible/engine/retirement";
import { stepSeed } from "../media/cross-seed";
import type { JobRow } from "../app-types";
import type { Transition } from "../db/operations";
import { jobPolicy, type MachineJob } from "../job-types";
import type { WorkerContext } from "./context";
import { notifyJobFailure } from "./failure";
import { runJobOperation, type JobClaim } from "./job-operation";
import { reconcileRegistration, type RegistrationCheck } from "./settle-add";
import { acquisitionTurn, acquisitionJournal, type AcquisitionWaits } from "./transfer-wait";

type State = Extract<Transition,{to:"ready"|"waiting"}>["state"];
export type Scope = {
  ctx:WorkerContext;
  job:JobRow;
  claim:JobClaim;
  journal:ReturnType<typeof acquisitionJournal>;
  waits:AcquisitionWaits;
  active():void;
  commit(write:()=>void):void;
};

type Retirement = Parameters<typeof beginRetirementPass>;
type Intent =
  | {intent:"reuse"; receipt:unknown}
  | {intent:"retire"; pending:Retirement[0]; inventories:Retirement[2]}
  | (AcquisitionPlan<"done"> & {
      requiresCommit?:boolean;
      demand?():{returned?:State;withdrawn?:boolean};
    });

export type Binding = {
  failure:string | ((error:unknown)=>string);
  settlement?(scope:Scope):RegistrationCheck;
  facts(scope:Scope):Intent|null|Promise<Intent|null>;
};

type Result = Transition | "parked";
type Turn = Omit<Scope,"commit">;
export async function* acquisitionProgram(turn:Turn, binding:Binding):Program<Result> {
  let write:(()=>void)|undefined;
  const scope:Scope = {...turn,commit(effect) {
    if (write) throw Error("Conflicting terminal writes");
    write = effect;
  }};
  const {ctx,job,claim,waits} = scope;
  let input:Intent|{intent:"settle";check:RegistrationCheck}|null;
  if (claim.stage === "settle-add") {
    if (!binding.settlement) throw Error("Unsupported registration settlement");
    input = {intent:"settle",check:binding.settlement(scope)};
  } else input = await binding.facts(scope);
  if (!input) return {to:"done"};
  switch (input.intent) {
    case "settle": return reconcileRegistration(ctx.repo,input.check,claim);
    case "retire": {
      const {deadline} = await beginRetirementPass(input.pending,Date.now,input.inventories);
      return deadline === null ? {to:"done"} : {to:"waiting",stage:"retire",deadline};
    }
    case "reuse":
      await stepSeed(ctx,job,claim.stage,input.receipt,waits);
      return {to:"done"};
    default:
      yield* fulfill(input);
  }
  if (ctx.repo.operations.get(claim.id)?.status === "cancelled") return "parked";
  // The last verified write and job acknowledgement share the lease fence.
  // No asynchronous publisher work may escape into this transaction.
  ctx.repo.operations.advance(claim,() => {
    scope.active();
    const demand = input.demand?.();
    if (demand?.returned !== undefined)
      return {to:"ready",stage:scope.journal.initial,state:demand.returned};
    if (demand?.withdrawn) return {to:"cancelled"};
    if (input.requiresCommit && !write) throw Error("Missing lifecycle transition");
    write?.();
    return {to:"done"};
  });
  return "parked";
}

export async function advanceAcquisition(ctx:WorkerContext, claim:JobClaim, kind:MachineJob,
  controller:Binding & {plan:typeof acquisitionProgram}) {
  if (claim.kind !== kind) throw Error("Acquisition claim does not match its handler");
  return runJobOperation(ctx.repo,claim,controller.failure,async (repo,job,active) => {
    const turn = await acquisitionTurn(repo.operations,claim,waits => {
      const {transferWait,publicationWait,deferProvider} = waits;
      const resume = claim.stage === "wait-provider" ? {...claim,stage:jobPolicy[kind].stage} : claim;
      const journal = acquisitionJournal(repo.operations,resume,jobPolicy[kind].stage,waits);
      return drive(controller.plan({
        ctx:{...ctx,repo,assertOperationActive:active,transferWait,publicationWait,deferProvider},
        job,claim:resume,journal,active,waits,
      },controller));
    });
    return turn.parked ? turn.next : turn.result;
  }, (job,code) => notifyJobFailure(ctx,job,code));
}
