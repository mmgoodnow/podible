import { apply } from "@podible/engine/step";
import type { Decision, Demand, Event, Facts } from "@podible/engine/values/engine";
import type { EngineRow } from "@podible/lifecycle/engine-commit";
import { receive, type Session } from "./lifecycle-session";

// Older standalone operations saved the state before their latest decision.
export function restoreTarget(state:Facts, last:Decision|null) {
  return last ? apply(state,last) : state;
}

// Offline replay for diagnostics and the one-time installation upgrade.
// Never evaluate historical policy or execute an instruction.
export function restore(id:string, rows:EngineRow[], prior?:Session):Session {
  let frame=prior;
  for (const row of rows) {
    frame=receive(id,row,frame && observed(frame,row));
    if (row.decision) {
      const last:Decision=JSON.parse(row.decision);
      frame={...frame,last,state:apply(frame.state,last)};
    }
  }
  if (!frame) throw Error("Empty engine journal");
  return frame;
}

// Only archived replay needs to reapply external facts observed after receipt
// persistence. A live operation refreshes these directly before its decision.
function observed(frame:Session,row:EngineRow) {
  if (!row.facts) return frame;
  const facts=JSON.parse(row.facts);
  const event:Event=JSON.parse(row.event);
  const result=event.kind==="receipt" ? event.receipt.result : undefined;
  let state=frame.state;
  if (facts?.lostLocal!==undefined) {
    if (result?.kind!=="publication" || !Array.isArray(facts.lostLocal) || !facts.lostLocal.length ||
        !facts.lostLocal.every((revision:unknown)=>state.local?.some(l=>l.revision===revision) &&
          state.versions.some(v=>v.status==="private" && v.reusedFrom?.revision===revision)))
      throw Error("Invalid local publication observation");
    state={...state,local:state.local?.filter(l=>!facts.lostLocal.includes(l.revision))};
  }
  if (facts?.audience) {
    if (!state.importGrant || result?.kind!=="publication" ||
        !Array.isArray(facts.audience) || facts.audience.some((d:Demand)=>d.state!=="wanted" || d.item!==state.importGrant!.item))
      throw Error("Invalid publication audience");
    state={...state,demands:facts.audience};
  }
  return {...frame,state};
}
