import type { WorkerServices } from "./context";
import { drive, fulfill, remainingDemand, type OutcomeKind, type AcquisitionPlan, type Program } from "@podible/engine/acquisition";
import { resumeRetirement } from "../media/torrent-retirement-worker";
import { executeSeed } from "../media/seed-execution";
import type { JobRow } from "../app-types";
import type { Transition } from "../db/operations";
import { jobPolicy, type MachineJob } from "../job-types";
import type { RequestTask } from "./media-adapters";
import { notifyJobFailure } from "./failure";
import { runJobOperation, type JobClaim, type JobOwner } from "./job-operation";
import { reconcileRegistration, type RegistrationCheck } from "./settle-add";
import { acquisitionTurn, acquisitionJournal, type AcquisitionWaits } from "./transfer-wait";

type State = Extract<Transition,{to:"ready"|"waiting"}>["state"];
export type Scope<C> = {
  ctx: C;
  job:JobRow;
  claim:JobClaim;
  journal:ReturnType<typeof acquisitionJournal>;
  waits:AcquisitionWaits;
  active():void;
  commit(write:()=>void):void;
};

export type Intent =
  | {intent:"settle"; check:RegistrationCheck}
  | {intent:"reuse"; receipt:import("../media/cross-seed-state").SeedReceipt}
  | {intent:"retire"; command:{id:string;workId:string}; active():void}
  | (AcquisitionPlan & {
      requiresCommit?:boolean;
      demand?:{outcome?:OutcomeKind;wanted():boolean;complete():boolean;state():State};
    });

type AcquisitionTask = RequestTask & Parameters<typeof resumeRetirement>[0] & Parameters<typeof executeSeed>[0]["ctx"]
  & { repo: Parameters<typeof reconcileRegistration>[0] };

export type Controller = {
  failure:string | ((error:unknown)=>string);
  read(scope: Scope<AcquisitionTask>):Intent|null|Promise<Intent|null>;
  plan:typeof acquisitionProgram;
};

type Result = Transition | "parked";
type Turn = Omit<Scope<AcquisitionTask>,"commit">;
export async function* acquisitionProgram(turn:Turn, read:Controller["read"]):Program<Result> {
  let write:(()=>void)|undefined;
  const scope: Scope<AcquisitionTask> = {...turn,commit(effect) {
    if (write) throw Error("Conflicting terminal writes");
    write = effect;
  }};
  const {ctx,claim,waits} = scope;
  const input = await read(scope);
  if (!input) return {to:"done"};
  switch (input.intent) {
    case "settle": return reconcileRegistration(ctx.repo,input.check,claim);
    case "retire": return resumeRetirement(ctx,input.command,input.active);
    case "reuse":
      await executeSeed({ctx,receipt:input.receipt,stage:claim.stage,state:JSON.parse(scope.journal.cursor.state_json ?? "null"),
        progress:{
          deferProvider:waits.deferProvider,
          deferRegistration:waits.deferRegistration,
          registration:scope.journal.registration,
          observe(transfer,state) {
            const group = [transfer];
            if (claim.stage==="observe-transfer") waits.resumeGroup(group);
            return waits.group(group,state);
          },
        }});
      return {to:claim.stage==="settle-add"?"cancelled":"done"};
    default:
      yield* fulfill(input);
  }
  if (ctx.repo.operations.get(claim.id)?.status === "cancelled") return "parked";
  // The last verified write and job acknowledgement share the lease fence.
  // No asynchronous publisher work may escape into this transaction.
  ctx.repo.operations.advance(claim,() => {
    scope.active();
    switch (remainingDemand(input.demand)) {
      case "resume": return {to:"ready",stage:scope.journal.initial,state:input.demand!.state()};
      case "cancel": return {to:"cancelled"};
    }
    if (input.requiresCommit && !write) throw Error("Missing lifecycle transition");
    write?.();
    return {to:"done"};
  });
  return "parked";
}

export async function advanceAcquisition(ctx: WorkerServices & Parameters<typeof notifyJobFailure>[0] & { repo: JobOwner<AcquisitionTask["repo"]> }, claim:JobClaim, kind:MachineJob,
  controller:Controller) {
  if (claim.kind !== kind) throw Error("Acquisition claim does not match its handler");
  return runJobOperation(ctx.repo,claim,controller.failure,async (repo,job,active) => {
    const turn = await acquisitionTurn(repo.operations,claim,waits => {
      const {transferWait,publicationWait,deferProvider} = waits;
      const resume = claim.stage === "wait-provider" ? {...claim,stage:jobPolicy[kind].stage} : claim;
      const journal = acquisitionJournal(repo.operations,resume,jobPolicy[kind].stage,waits);
      return drive(controller.plan({
        ctx:{...ctx,repo,assertOperationActive:active,transferWait,publicationWait,deferProvider},
        job,claim:resume,journal,active,waits,
      },controller.read));
    });
    return turn.parked ? turn.next : turn.result;
  }, (job,code) => notifyJobFailure(ctx,job,code));
}
