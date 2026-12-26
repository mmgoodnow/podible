import { sql, typedAll } from "@podible/database";
import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { familyById, familyByStorage, requireFamilyIdentity, type FamilyIdentity } from "@podible/application/formats";
import { admissionEligibility, admissionGroups, dispatchAdmission, planAdmission, type Resume } from "@podible/engine/demand";
import { admitOnce, AttemptStore, LifecycleStore, type Owner } from "@podible/lifecycle/store";
import { ensureJob, linkJob } from "../job-records";
import { admissionEvidence, type AdmissionInput, type AdmissionJob, type Coverage, type LatestSelection } from "./admission-evidence";
import { relinquishFailed, reservedJobs } from "./job-links";

export type { VideoInput } from "./admission-evidence";
export type AdmissionCommand = AdmissionInput & {commandId?:string};
type AdmissionJobs = {
  readonly familyIdentities:readonly FamilyIdentity[];
  latestSelection:LatestSelection;
  resumeWriters(actions:readonly Resume[]):void;
  getJobExecution(id:number):{run_id:string}|null;
  enqueueExecution(id:number,input:AdmissionJob):void;
};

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

export function admit(db:Database, command:AdmissionCommand, jobs:AdmissionJobs) {
  const registrations = jobs.familyIdentities;
  const registration = requireFamilyIdentity(familyById(command.family ?? command.kind,registrations));
  const scope = admissionEvidence[registration.adapter](db,command,jobs.latestSelection.bind(jobs));
  const anchor = membership(db,scope,registration,registrations);
  const {receipt,reason,qualification,requiredRequest,search} = scope;
  const digest = createHash("sha256").update(JSON.stringify(receipt?.identity ?? command)).digest("hex");
  return admitOnce(db,receipt ? receipt.prefix+digest : command.commandId,digest,anchor,commandId=>{
    const store = new LifecycleStore(db);
    const attempts = new AttemptStore(db);
    const {lookup,existing,missingOwner} = scope.facts();
    const members = search ? [] : scope.members.map(({id,eligibleAt,eligibility,group}) =>
      ({id,eligibleAt,eligibility,group,active:store.item(id).active}));
    const {satisfied,deferred,wholeRoster} = admissionEligibility(members,
      "requestId" in command && command.requestId !== undefined ? "ensure" : "attempt",reason,Date.now());
    const groups = search ? new Map([[search,search]]) : new Map(scope.members.map(m=>[m.id,m.group ?? "group"]));
    const excluded = new Set(deferred);
    const eligible = [...groups.keys()].filter(id=>!excluded.has(id));
    const writers = reservedJobs(db,eligible,lookup);
    const plan = planAdmission<string,Owner>(existing ? [] : eligible,writers,satisfied);
    if (existing) plan.joined.push(existing);
    if (missingOwner && plan.needed.length) throw Error(missingOwner);
    if (!search && !(wholeRoster && plan.joined.length)) relinquishFailed(db,writers,plan.needed);
    const result = dispatchAdmission(plan,{
      resume:actions=>jobs.resumeWriters(actions),
      wholeRoster,
      partition:needed=>admissionGroups(needed,groups,scope.limit ?? Number.MAX_SAFE_INTEGER),
      start(batch):Owner {
        const now = new Date().toISOString();
        const itemIds = search ? [] : batch;
        const codec = scope.encode(itemIds);
        // Reserve first unless the persisted job number is part of the grant.
        const input = {...codec.input,type:registration.jobs.acquire};
        let allocated:ReturnType<typeof ensureJob>|undefined;
        const allocate = () => allocated ??= ensureJob(db,input,input.payload,now);
        const grant = typeof codec.grant==="function" ? codec.grant(allocate()) : codec.grant;
        const granted = new Set(grant.itemIds);
        if (itemIds.length!==grant.itemIds.length || itemIds.some(id=>!granted.has(id)))
          throw Error("Discovery job changed admission coverage");
        const {id,key,authority} = grant;
        if (itemIds.length) store.qualify({reason,itemIds},qualification && {
          ...qualification,independent:authority==="independent",
        });
        else if (!requiredRequest) throw Error("Missing acquisition authorization");
        attempts.start({id,reason,createdAt:now,itemIds,authority,requiredRequest});
        const row = allocate();
        if (row.acquisition_id || jobs.getJobExecution(row.id)) throw Error("Conflicting admission job");
        linkJob(db,row.id,id);
        const decision = codec.decision && JSON.stringify(codec.decision);
        if (decision) attempts.saveDecision(id,decision);
        codec.project?.(now,decision);
        jobs.enqueueExecution(row.id,input);
        return {id,jobId:row.id,key};
      },
    });
    return {...result,commandId,satisfied:[...satisfied],deferred};
  });
}
