import { runEffect } from "@podible/lifecycle/engine-decision";
import type { Action, Decision, Event, Facts, Input, Receipt, Wake } from "@podible/engine/values/engine";
import type { Transition } from "@podible/operations/store";
import type { SyncTransactionCallback } from "../../db-transaction";

export type LifecycleTurn = {
  active():void;
  check():void;
  transaction<T>(action:SyncTransactionCallback<T>):T;
};
export type Frame = {turn:number;state:Facts;input:Input;last:Decision|undefined};
export type Observation = {result:Receipt["result"];facts?:object;metainfo?:Uint8Array};
type Terminal = Transition | {to:"handoff"};
export type Execution = {
  read():Frame;
  check():void;
  project(decision:Decision,next:Facts):void;
  append(event:Event,observation?:Observation):void;
  observe(action:Action):Promise<Observation>;
  submitted?():boolean;
  interrupt?(wake:Wake):Promise<boolean>;
  finish():Terminal;
};
type Decide = (state:Facts,input:Input,project:Execution["project"])=>Decision;

// The lease fences every commit. Each durable action is observed at most
// once per attempt. Recovered adds with an unknown result are reconciled
// by the reducer before the host can issue any further client mutation.
export async function driveLifecycle(turn:LifecycleTurn,work:Execution,decide:Decide):Promise<Terminal> {
  let resuming=true;
  for (let budget=0;budget<128;budget++) {
    turn.active();
    const {state,input,last,turn:index}=work.read();
    if (!last) {
      turn.transaction(()=>{
        work.check();
        decide(state,input,work.project);
      });
      resuming=false;
      continue;
    }
    const dispatched=runEffect(last,async action=>{
      const uncertain=resuming && (action.kind==="add" || (action.kind==="reuse-add" && work.submitted?.()));
      if (uncertain) return {result:{kind:"unknown",reason:"uncertain-effect"}} as const;
      work.check();
      return work.observe(action);
    },(event,observation)=>turn.transaction(()=>work.append(event,observation)));
    if (!dispatched) {
      const wake=state.wakes.reduce<Wake|undefined>((first,w)=>!first || w.at<first.at ? w : first,undefined);
      if (!wake) return work.finish();
      if (await work.interrupt?.(wake)) continue;
      const deadline=Date.parse(wake.at);
      if (deadline>Date.now()) return {to:"waiting",stage:"run",deadline,state:{turn:index,wake:wake.why}};
      turn.transaction(()=>work.append({kind:"due",wake}));
      continue;
    }
    await dispatched;
    resuming=false;
  }
  throw Error("Lifecycle turn budget exhausted");
}
