import { expect, test } from "bun:test";
import { apply, emptySlice } from "@podible/engine/step";
import type { Action, Decision, Event, Input, Wake } from "@podible/engine/values/engine";
import { currentWork, decide, lastDecision } from "@podible/lifecycle/engine-decision";
import { appendEvent, clearTarget, commitEvent, descriptor, forgetExecution } from "@podible/lifecycle/engine-commit";
import { openDatabase } from "../../src/db";

const at="2026-04-15T10:00:00.000Z";
const first:Wake={id:"a",at,why:"transfer-poll",subject:"transfer-a"};
const second:Wake={...first,id:"b",subject:"transfer-b"};
const owner="acquisition";
const guards=[{scope:"lease",id:owner,revision:"0"}] as const;
const setup:Event={kind:"capacity",resource:{device:"library",reservedBytes:0,online:true}};

function fixture() {
  const db=openDatabase(":memory:");
  db.run("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES(?,'initial','open',?)",[owner,at]);
  let state=emptySlice(guards);
  function append(turn:number,event:Event=setup) {
    const input:Input={id:"event-"+turn,at,event};
    db.transaction(()=>appendEvent(db,input,{}, {acquisitionId:owner,turn}))();
    return input;
  }
  function commit(input:Input,action?:Action,wakes:Wake[]=[],changes:Decision["changes"]=[],project=()=>{}) {
    const decision:Decision={guards,changes,wakes,reasons:[],effects:action ? [{id:"intent",action,guards}] : []};
    const next=apply(state,decision);
    db.transaction(()=>commitEvent(db,input,state,decision,next,undefined,currentWork(decision),project))();
    state=next;
  }
  const work=():unknown[][]=>db.query("SELECT turn,decided,action_kind,pending_write,transfer_id FROM lifecycle_engine_work").values();
  const wakes=()=>db.query("SELECT subject,at FROM lifecycle_engine_wakes ORDER BY id").values();
  const forget=db.transaction(()=>forgetExecution(db,[owner]));
  return {db,append,commit,work,wakes,forget,[Symbol.dispose]:()=>db.close()};
}

test("current work tracks the whole applied wake set and rolls back with a failed projection",()=>{
  using f=fixture();
  const input=f.append(0);
  expect(()=>f.append(1)).toThrow("Out of order");
  expect(()=>f.commit(input,undefined,[first],[],()=>{throw Error("interrupted");})).toThrow("interrupted");
  expect(f.work()).toEqual([[0,0,null,0,null]]);
  expect(f.wakes()).toEqual([]);
  expect(f.db.query("SELECT event_id FROM lifecycle_engine_pending").get()).toEqual({event_id:input.id});
  expect(()=>f.commit({...input,at:"different"})).toThrow("Stale engine decision");
  f.commit(input,undefined,[first,second]);
  expect(()=>f.commit(input)).toThrow("Stale engine decision");
  expect(f.db.query("SELECT turn FROM lifecycle_engine_pending").all()).toEqual([]);
  expect(f.wakes()).toEqual([[first.subject,at],[second.subject,at]]);
  expect(()=>f.append(2)).toThrow("Out of order");
  const next=f.append(1,{kind:"due",wake:first});
  expect(f.wakes()).toEqual([]);
  expect(()=>f.forget()).toThrow("Unresolved acquisition");
  expect(()=>f.db.exec("DELETE FROM lifecycle_engine_work")).toThrow("Unresolved acquisition");
  f.commit(next,{kind:"observe-transfer",transfer:first.subject},[],[{kind:"cancel-wake",id:first.id}]);
  expect(f.work()).toEqual([[1,1,"observe-transfer",0,first.subject]]);
  expect(f.wakes()).toEqual([[second.subject,at]]);
  const replaced={...second,at:"2026-04-15T10:05:00.000Z"};
  f.commit(f.append(2),undefined,[replaced]);
  expect(f.wakes()).toEqual([[second.subject,replaced.at]]);
  f.forget();
  expect(f.wakes()).toEqual([]);
  expect(f.work()).toEqual([]);
  expect(f.db.query("SELECT turn FROM lifecycle_engine_pending").all()).toEqual([]);
});

test("only an exact ready receipt lifts the publication fence before a decision",()=>{
  const bindings=[{index:0,file:"file",revision:"revision"}] as const;
  const target={version:"version",destination:"library",bindings};
  for (const kind of ["publish","check-publication"] as const) {
    using f=fixture();
    f.commit(f.append(0),{kind,...target});
    expect(f.work()).toEqual([[0,1,kind,1,null]]);
    for (const mismatch of ["intent","version","destination","pending","exact"]) {
      const receipt:Event={kind:"receipt",receipt:{at,intent:mismatch==="intent" ? "other" : "intent",
        result:{kind:"publication",value:{...target,id:"result",
          version:mismatch==="version" ? "changed" : target.version,
          destination:mismatch==="destination" ? "other" : target.destination,
          result:mismatch==="pending" ? {kind:"pending"} : {kind:"ready",proof:"verified",at}}}}};
      expect(()=>f.db.transaction(()=>{
        f.append(1,receipt);
        expect(f.work()).toEqual([[1,0,null,mismatch==="exact" ? 0 : 1,null]]);
        f.forget();
      })()).toThrow("Unresolved acquisition");
    }
  }
});

test("only the current target input authorizes a commit and only its settled turn can be cleared",()=>{
  using db=openDatabase(":memory:");
  const target="reuse:operation";
  const state=emptySlice([{scope:"owners",id:target,revision:"1"}]);
  const input:Input={id:"first",at,event:setup};
  const bytes=new Uint8Array([1,2,3]);
  db.transaction(()=>appendEvent(db,input,{target,state,metainfo:bytes}))();
  const process=db.transaction((i:Input,s=state)=>decide(db,s,i,undefined,{pending:true}));
  const first=lastDecision(db,target)!;
  expect(first.last).toBeUndefined();
  expect(()=>db.transaction(()=>clearTarget(db,target,first.turn))()).toThrow("Stale engine target");
  expect(()=>process(input,{...state,guards})).toThrow("Stale engine decision");
  process(input);
  const updated=lastDecision(db,target)!;
  expect(updated.last).toBeDefined();
  const next={...input,id:"second"};
  db.transaction(()=>appendEvent(db,next,{target,state:updated.state}))();
  expect(()=>process(input)).toThrow("Stale engine decision");
  process(next,updated.state);
  const current=lastDecision(db,target)!;
  expect(current.turn).toBeGreaterThan(first.turn);
  expect(()=>db.transaction(()=>clearTarget(db,target,first.turn))()).toThrow("Stale engine target");
  expect([...descriptor(db,target)!]).toEqual([...bytes]);
  db.transaction(()=>clearTarget(db,target,current.turn))();
  expect(lastDecision(db,target)).toBeUndefined();
  expect(descriptor(db,target)).toBeUndefined();
});
