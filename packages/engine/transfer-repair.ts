import type { Action, Change, Facts, Input, Reason, Wake } from "./values/engine";

// No acquisition is required. A daemon's "complete" flag alone never
// authorizes a restart. The check must belong to this repair.
export function repairTransfer(s:Facts,{event,at}:Input):{
  changes:Change[]; reason:Reason; action?:Action; wake?:Wake;
} {
  const changes:Change[]=[];
  const guard=s.guards[0];
  const {id:transfer,revision}=guard;
  const stale={changes,reason:"stale" as const};
  if (guard.scope!=="transfer" || s.guards.length!==1) return stale;
  const command=(action:Action)=>({changes,action,reason:"repair" as const});
  if (event.kind==="due") {
    const wake=s.wakes.find(w=>w.id===event.wake.id && w.subject===transfer && w.why==="transfer-poll");
    if (!wake || wake.at!==event.wake.at || event.wake.subject!==transfer || event.wake.why!==wake.why ||
        (!event.signal && wake.at>at)) return stale;
    changes.push({kind:"cancel-wake",id:wake.id});
    return command({kind:"observe-transfer",transfer});
  }
  const receipt=event.kind==="receipt" ? event.receipt : undefined;
  const row=event.kind==="layout-observed" ? event : receipt?.result;
  const previous=s.intents.at(-1);
  if (row?.kind!=="layout-observed" || row.target!==transfer || row.revision!==revision) return stale;
  if (receipt) {
    if (!previous || previous.id!==receipt.intent || s.receipts.some(r=>r.intent===receipt.intent) ||
        previous.guards.length!==1 || previous.guards[0].scope!=="transfer" ||
        previous.guards[0].id!==transfer || previous.guards[0].revision!==revision) return stale;
    changes.push({kind:"record-receipt",receipt});
  } else if (previous) return stale;
  const last=previous?.action.kind;
  const wait=()=>({changes,reason:"awaiting-evidence" as const,wake:{
    id:"transfer-poll:"+transfer,subject:transfer,why:"transfer-poll" as const,at:new Date(Date.parse(at)+5000).toISOString(),
  }});
  if (row.state==="absent") return {changes,reason:last==="remove-registration"?"repaired":"stale"};
  if (row.removable && row.removing) return command({kind:"remove-registration",transfer});
  if (!row.protected || row.blocked || row.state==="downloading")
    return row.state!=="inactive" && last!=="stop-transfer"
      ? command({kind:"stop-transfer",transfer}) : {changes,reason:"protected"};
  if (row.missing) {
    if (!row.repairable) return {changes,reason:"unavailable"};
    if (row.state==="checking" || last==="stop-transfer" && row.state!=="inactive") return wait();
    return row.state==="inactive" ? command({kind:"repair-view",target:transfer,revision})
      : command({kind:"stop-transfer",transfer});
  }
  if (last==="repair-view") return command({kind:"recheck-transfer",transfer,revision});
  if (row.state==="checking") return last ? wait() : {changes,reason:"duplicate"};
  if (row.mismatch) {
    if (row.removable) return command({kind:"remove-registration",transfer});
    return row.state!=="inactive" && last!=="stop-transfer" ?
      command({kind:"stop-transfer",transfer}) : {changes,reason:"conflict"};
  }
  if (!last) return {changes,reason:"duplicate"};
  if (!s.intents.some(i=>i.action.kind==="recheck-transfer" && i.action.revision===revision))
    return {changes,reason:"protected"};
  if (!row.verified) return wait();
  if (row.state==="seeding") return {changes,reason:"repaired"};
  return last==="resume-transfer" ? wait() : command({kind:"resume-transfer",transfer});
}
