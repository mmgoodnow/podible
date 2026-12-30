import { runEffect } from "@podible/lifecycle/engine-decision";
import type { Commit } from "@podible/lifecycle/engine-journal";
import type { Action, Decision, Event, Facts, Input, Receipt, Wake } from "@podible/engine/values/engine";
import type { Transition } from "@podible/operations/store";
import type { ExecutionTurn } from "../turn";

export type LifecycleTurn = ExecutionTurn;
export type Frame = {turn:number;state:Facts;input:Input;last:Decision|undefined};
export type Observation = {result:Receipt["result"];facts?:object;metainfo?:Uint8Array};
type Terminal = Transition | {to:"handoff"};
export type Execution = {
  publicationSource?:string;
  read():Frame;
  check(action?:Action):void;
  project(decision:Decision,next:Facts,commit:Commit):void;
  reconcilePublicationChanges?():Promise<void>;
  append(event:Event,observation?:Observation):void;
  observe(action:Action):Promise<Observation>;
  submitted?():boolean;
  interrupt?(wake:Wake):Promise<boolean>;
  finish():Terminal;
};
type PollSignals = {
  next(wakes: readonly Wake[], turn: number): Wake | undefined;
  consume(wake: Wake): void;
};
type Decide = (state:Facts,input:Input,project:Execution["project"])=>Decision;

// A client or publication write must remain fenced until its receipt has
// projected the new ownership. A transfer poll may also resume a protected
// seed. New action types take the conservative path until classified.
function receiptBoundary(action:Action):"read"|"publication"|"atomic" {
  switch (action.kind) {
    case "lookup": case "search": case "read-listings": case "read-files":
    case "assist": case "get-file-list": case "reuse-metadata": case "inspect": case "measure":
      return "read";
    case "publish": case "check-publication":
      return "publication";
    default:
      return "atomic";
  }
}

// The lease fences every commit. Each durable action is observed at most
// once per attempt. Recovered adds with an unknown result are reconciled
// by the reducer before the host can issue any further client mutation.
export async function driveLifecycle(turn:LifecycleTurn,work:Execution,decide:Decide,
  yieldToReady:()=>boolean, signals?:PollSignals):Promise<Terminal | {to:"yielded"}> {
  function project({state,input}:Frame) {
    work.check();
    decide(state,input,work.project);
  }
  let resuming=true;
  for (let budget=0;budget<128;budget++) {
    turn.active();
    const frame=work.read();
    const {state,last,turn:index}=frame;
    if (!last) {
      turn.transaction(()=>project(frame));
      resuming=false;
      continue;
    }
    // The activation is durable. A crash before cleanup replays this same
    // decision before the next effect or lease handoff, outside SQLite.
    if (last.changes.some(c=>c.kind==="retire" || (c.kind==="activate" && c.previous!==null)))
      await work.reconcilePublicationChanges?.();
    const dispatched=runEffect(last,async action=>{
      const boundary=receiptBoundary(action);
      const uncertain=resuming && (action.kind==="add" || (action.kind==="reuse-add" && work.submitted?.()));
      if (uncertain) return {boundary,result:{kind:"unknown",reason:"uncertain-effect"}} as const;
      work.check(action);
      return {...await work.observe(action),boundary};
    },(event,{boundary,...observation})=>turn.transaction(()=>{
      work.append(event,observation);
      // External client writes and transfer ownership commit together. A
      // publication needs its exact verified file proof to survive a crash
      // before activation. Its grant stays fenced until the next decision,
      // and we never yield in that interval.
      if (boundary==="atomic") project(work.read());
      return boundary;
    }));
    if (!dispatched) {
      const wake=state.wakes.reduce<Wake|undefined>((first,w)=>!first || w.at<first.at ? w : first,undefined);
      if (!wake) return work.finish();
      if (await work.interrupt?.(wake)) continue;
      const signal=signals?.next(state.wakes,index);
      if (signal && signals) {
        turn.transaction(()=>{
          signals.consume(signal);
          work.append({kind:"due",wake:signal,signal:signal.why==="retry" ? "retry" : signal.why==="publication-poll" ? "publication" : "transfer"});
        });
        continue;
      }
      const deadline=Date.parse(wake.at);
      if (deadline>Date.now()) {
        const polls=state.wakes.filter(w=>w.why==="transfer-poll").map(w=>w.subject);
        return {to:"waiting",stage:"run",deadline,state:{turn:index,wake:wake.why,...(polls.length && {polls})}};
      }
      turn.transaction(()=>work.append({kind:"due",wake}));
      continue;
    }
    const boundary=await dispatched;
    // Pause on a durable, undecided observation. A just-projected write may
    // have authorized the next add, which must not be mistaken for a lost reply.
    if (boundary==="read" && yieldToReady()) return {to:"yielded"};
    resuming=false;
  }
  throw Error("Lifecycle turn budget exhausted");
}
