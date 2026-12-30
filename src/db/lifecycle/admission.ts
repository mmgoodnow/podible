import { sql, typedAll, typedGet } from "@podible/database";
import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { familyById, familyByStorage, requireFamilyIdentity, type FamilyIdentity } from "@podible/application/formats";
import type { ReservationRequest } from "@podible/engine/values/engine";
import { decide, emptySlice } from "@podible/lifecycle/engine-decision";
import { admitOnce, AttemptStore, LifecycleStore, type Owner, type Receipt } from "@podible/lifecycle/store";
import { scheduleAcquisition } from "./acquisition-schedule";
import { admissionEvidence, type AdmissionInput, type Coverage } from "./admission-evidence";
import { reservedAcquisitions } from "./reservations";
import { waitingForRelease } from "./transfer-signals";
import { OperationStore } from "../operations";

export type { VideoInput } from "./admission-evidence";
export type AdmissionCommand = AdmissionInput & {commandId?:string; signal?:ReservationRequest["signal"]};
type Registry = { readonly familyIdentities:readonly FamilyIdentity[] };

// Verify even a replay or join against the persisted work. The registration
// name and its storage key are different namespaces, never aliases.
function membership(db:Database,scope:Coverage,registration:FamilyIdentity,registrations:readonly FamilyIdentity[]) {
  const anchor = scope.members[0] ?? scope.anchor;
  if (!anchor) throw Error("Missing admission membership");
  const members = scope.members.length ? scope.members : [anchor];
  const ids = members.map(member=>member.id);
  if (new Set(ids).size!==ids.length) throw Error("Ambiguous admission membership");
  const rows = typedAll(db,sql<{family:string;format:string;policyKey:string}>`
    SELECT w.family,i.format,i.policy_key AS policyKey FROM json_each(${JSON.stringify(ids)}) m
    JOIN lifecycle_items i ON i.id=m.value JOIN lifecycle_works w ON w.id=i.work_id
    WHERE i.work_id=${scope.workId} ORDER BY m.key`);
  if (rows.length!==members.length || familyByStorage(rows[0]!.family,registrations)!==registration ||
      rows.some((row,index)=>{
        const member = members[index]!;
        return !registration.formats.some(format=>format===row.format) ||
          (member.format!==undefined && member.format!==row.format) ||
          (member.policyKey!==undefined && member.policyKey!==row.policyKey);
      })) throw Error("Mismatched admission membership");
  return anchor.id;
}

export function admit(db:Database, command:AdmissionCommand, registry:Registry) {
  const registrations = registry.familyIdentities;
  const registration = requireFamilyIdentity(familyById(command.family ?? command.kind,registrations));
  const scope = admissionEvidence[registration.adapter](db,command);
  const anchor = membership(db,scope,registration,registrations);
  const {receipt,reason,qualification,requiredRequest,search} = scope;
  const digest = createHash("sha256").update(JSON.stringify(receipt?.identity ?? command)).digest("hex");
  return admitOnce(db,receipt ? receipt.prefix+digest : command.commandId,digest,anchor,commandId=>{
    const store = new LifecycleStore(db);
    const attempts = new AttemptStore(db);
    const {lookup,existing,missingOwner} = scope.facts();
    const members = search ? [] : scope.members.map(({id,eligibleAt,playback,group}) => ({
      id, active:store.item(id).active,
      ...(eligibleAt!==undefined && {eligibleAt}), ...(playback!==undefined && {playback}), ...(group && {group}),
    }));
    const writers = reservedAcquisitions(db, search ? [search] : members.map(m=>m.id), lookup, reason==="initial" && !search);
    // Only an idle operation at the latest committed retry qualifies. A
    // manually pinned choice or an unresolved write keeps its original owner.
    const waiting = scope.explicitChoice && writers.length===1 ? typedGet(db,sql<{id:string}>`
      SELECT a.id FROM lifecycle_acquisitions a JOIN operations o ON o.id='acquisition:'||a.id
      WHERE a.id=${writers[0]!.writer.id} AND a.status='open' AND a.authority='request'
        AND a.decision_json IS NULL AND o.kind='acquisition' AND o.stage='run'
        AND o.lease IS NULL AND o.input_json->>'$.acquisitionId'=a.id AND ${waitingForRelease("o")}`) : undefined;
    const request:ReservationRequest = {
      work:scope.workId,reason,members,
      ...(command.signal && {signal:command.signal}),
      intent:scope.intent,
      ...(scope.explicitChoice && {explicitChoice:true}),
      owners:writers.map(({items,footprint,writer})=>({...writer,items,footprint,
        ...(waiting?.id===writer.id && {waitingForRelease:true as const})})),
      ...(search && {search}), ...(existing && {prior:existing.id}), ...(scope.limit!==undefined && {limit:scope.limit}),
    };
    const revision = createHash("sha256").update(JSON.stringify(request)).digest("hex");
    const state = emptySlice([{scope:"owners",id:scope.workId,revision}]);
    const at = new Date().toISOString();
    let receipt: Receipt | undefined;
    decide(db,state,{id:"admission:"+commandId,at,event:{kind:"reserve-items",request}},(_decision,next)=>{
      const allocation = next.allocation;
      if (!allocation || allocation.work!==scope.workId || allocation.reason!==reason)
        throw Error("Missing admission decision");
      if (missingOwner && allocation.start.length) throw Error(missingOwner);
      const owners = new Map<string,Owner>(writers.map(row=>[row.owner.id,row.owner]));
      if (existing) owners.set(existing.id, existing);
      const joined = allocation.joined.map(id => {
        const acquisition = owners.get(id);
        if (!acquisition) throw Error("Unknown reservation owner");
        return { acquisition,shared:true };
      });
      for (const grant of allocation.release) {
        const reservation = attempts.reservation(grant.id);
        if (reservation.authority!=="request" || reservation.uncertain)
          throw Error("Incomplete acquisition authorization");
        if (grant.cancelWait && (waiting?.id!==grant.id || !new OperationStore(db,()=>{}).cancel("acquisition:"+grant.id)))
          throw Error("Idle search changed during admission");
        if (grant.finish) attempts.finish(grant.id,at,grant.cancelWait ? "cancelled" : "finished");
        else attempts.handoff(grant.id,[...grant.items]);
      }
      for (const {id,action} of allocation.resume) {
        if (action==="restart") attempts.reopen(id,at);
        scheduleAcquisition(db,id,action);
      }
      const created = allocation.start.map(batch=>{
        const codec = scope.encode([...batch]);
        const {id,key,authority,itemIds} = codec.grant;
        const granted = new Set(itemIds);
        if (batch.length!==granted.size || batch.some(item=>!granted.has(item)))
          throw Error("Changed admission coverage");
        if (itemIds.length) store.qualify({reason,itemIds},qualification && {
          ...qualification,independent:authority==="independent",
        });
        else if (!requiredRequest) throw Error("Missing acquisition authorization");
        attempts.start({id,reason,createdAt:at,itemIds,authority,requiredRequest});
        const decision = codec.decision && JSON.stringify(codec.decision);
        if (decision) attempts.saveDecision(id,decision);
        codec.project?.(at,decision);
        scheduleAcquisition(db,id);
        return {acquisition:key===undefined ? {id} : {id,key},shared:false};
      });
      receipt = {commandId,primary:created[0] ?? joined[0],all:[...joined,...created],
        satisfied:[...allocation.satisfied],deferred:[...allocation.deferred]};
    });
    if (!receipt) throw Error("Missing admission receipt");
    return receipt;
  });
}
