import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import { orderedRegistration } from "@podible/engine/parts";
import { feedBatches } from "@podible/engine/feed";
import type { Database } from "bun:sqlite";
import { AttemptStore, InventoryStore, DemandStore, LifecycleStore, retainedVersionFiles } from "@podible/lifecycle/store";
import { RetirementStore } from "@podible/lifecycle/retirement";
import type { JobStore } from "../job-store";
import type { RequestRestoration } from "../retention-relations";
import type { DownloadLocation } from "@podible/engine/observation";
import type { FileRecord, ItemScope, Work } from "@podible/engine/item";
import { familyById, familyByStorage, orderedJobs } from "@podible/application/formats";
import type { ItemCommand, Selection } from "@podible/application/item-command";
import { itemCommand, itemJobKey } from "@podible/application/item-command";
import { reservedJobs } from "./job-links";

type Jobs = Pick<JobStore,"transaction" | "withdrawWork" | "cancelAcquisition" | "admit" | "acquisitionParts" | "familyIdentities">;
type OrderedChoice = {id:string; writer:number};

/** Job identity and request membership are committed with the lifecycle
 * command. A caller cannot supply a user, file, transfer or attempt ID. */
export class ItemJobs {
  readonly store: LifecycleStore;
  readonly retirement: RetirementStore;
  constructor(private db: Database, private jobs: Jobs, guard: () => void,
    private retention: RequestRestoration) {
    this.store = new LifecycleStore(db, undefined, guard);
    this.retirement = new RetirementStore(db,guard);
  }

  // A returning request may find its predecessor's add before cancellation
  // settles. A hash held by an unrelated operation is not permission to join.
  withdrawnDownload(id:string, {transfer,release}:Selection) {
    if (this.store.status(id) !== "cancelled") return false;
    const latest = new AttemptStore(this.db).decisions(id).at(-1);
    if (latest?.event !== "candidate-selected") return false;
    const decision = JSON.parse(latest.reference);
    return decision.transferId === transfer.id && decision.releaseId === release.id;
  }

  assertDownload(acquisitionId:string, part:Selection, location:DownloadLocation) {
    this.assertSelection(acquisitionId,part);
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_transfers").select("id").where("id", "=", part.transfer.id)
      .where("registration_id", "is not", null).where("backend", "is", null).where("ownership_tag", "is", null)
      .where("offer_key", "=", part.release.id).where("location_json", "=", JSON.stringify(location))))
      throw Error("Unverified transfer ownership");
  }

  family(workId: string) {
    const work = typedGet(this.db, dbSql.selectFrom("lifecycle_works").select("family").where("id", "=", workId));
    if (!work) throw new Error("Unknown work");
    return work.family;
  }

  private admission(workId:string) {
    const registration = familyByStorage(this.family(workId),this.jobs.familyIdentities);
    if (registration.adapter!=="ordered") throw Error("Mismatched admission command");
    return {kind:"items",family:registration.family} as const;
  }

  owned(requestId: string, userId: number) {
    return new DemandStore(this.db).owned(requestId,userId);
  }

  feedRequests(workId:string,limit?:string[]) {
    // A shared item needs one admission receipt even when the batch misses.
    const rows = typedAll(this.db, sql<{requestId:string;userId:number;id:string}>`
      SELECT d.id requestId,d.user_id userId,i.id FROM lifecycle_demands d
      JOIN lifecycle_items i ON i.id=d.item_id
      WHERE i.work_id=${workId} AND d.withdrawn_at IS NULL AND d.user_id IS NOT NULL
        AND (${limit ? JSON.stringify(limit) : null} IS NULL OR i.id IN (SELECT value FROM json_each(${limit ? JSON.stringify(limit) : null})))
        AND NOT EXISTS (SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=d.item_id)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_publications p WHERE p.item_id=d.item_id AND p.status='active')
      ORDER BY count(*) OVER (PARTITION BY d.id) DESC,d.id,i.id`);
    const requests = new Map<string,{owner:{requestId:string;userId:number};ids:string[]}>();
    const seen = new Set<string>();
    for (const {requestId,userId,id} of rows) {
      seen.add(id);
      const request = requests.get(requestId) ?? {owner:{requestId,userId},ids:[]};
      request.ids.push(id);
      requests.set(requestId,request);
    }
    if (!seen.size) return [];
    const ids = [...seen].sort();
    const busy = new Set(reservedJobs(this.db,ids).filter(row=>row.occupied).flatMap(row=>row.items));
    return feedBatches([...requests.values()],ids.map(id=>({id,busy:busy.has(id)})),false,
      items=>[items.filter(item=>!item.busy),items.filter(item=>item.busy)].filter(group=>group.length));
  }

  request(userId: number, family: string, work: Work) {
    return this.jobs.transaction(() => {
      const registration = familyById(family,this.jobs.familyIdentities);
      if (registration.adapter!=="ordered") throw Error("Mismatched admission command");
      if (work.items.some(item=>!registration.formats.includes(item.format))) throw Error("Unregistered item format");
      const { requestId,itemIds } = new DemandStore(this.db).submit({
        ...work, family:registration.storageFamily, userId, source:"direct", mode:"exact",
      },new Date().toISOString());
      this.retention.restoreRequestedItems(itemIds);
      const jobId = this.jobs.admit({...this.admission(work.workId),requestId,userId,reason:"initial"}).primary?.acquisition.jobId ?? null;
      return { requestId,jobId };
    });
  }

  change(requestId: string, userId: number, action: "upgrade" | "withdraw") {
    return this.jobs.transaction(() => {
      const { workId } = this.owned(requestId,userId);
      const admission = this.admission(workId);
      if (action !== "withdraw") {
        const jobId = this.jobs.admit({...admission,requestId,userId,reason:action}).primary?.acquisition.jobId ?? null;
        return { requestId,jobId };
      }
      const plan = this.store.withdraw(requestId,userId);
      for (const {job_id} of typedAll(this.db, dbSql.selectFrom("lifecycle_reuse_operations").select("job_id")
        .where("outcome_kind", "is", null).where(sql<boolean>`value_json->>'$.command.grant.requestId'=${requestId}`))) {
        if (job_id === null) throw Error("Missing reuse job");
        this.jobs.cancelAcquisition(job_id);
      }
      const jobId = this.jobs.withdrawWork(plan,{
        ownership: {
          job: () => orderedJobs.acquire,
          matches(id,payload,reason,key) {
            const command = itemCommand.parse(payload);
            return command.id === id && command.workId === workId && command.action === reason && key === itemJobKey(id,command.feed);
          },
        },
      });
      return { requestId,jobId };
    });
  }

  files(versionId: string, itemId: string) {
    return this.versionFiles(versionId,[itemId])[0]!.files;
  }

  versionFiles(versionId: string, items: readonly string[]) {
    const files = new Map(items.map(id => [id,[] as FileRecord[]]));
    const rows = typedAll(this.db, sql<FileRecord & {item_id:string}>`
      SELECT item_id,id,path,size_bytes AS sizeBytes FROM (${retainedVersionFiles(JSON.stringify(items))})
      WHERE version_id=${versionId} ORDER BY item_id,sequence`);
    for (const {item_id,...file} of rows) files.get(item_id)!.push(file);
    return items.map(itemId => ({itemId,files:files.get(itemId)!}));
  }

  registrationFiles(transferId: string) {
    return typedAll(this.db, sql<FileRecord>`
      SELECT f.id,f.path,f.size_bytes AS sizeBytes FROM lifecycle_transfer_files x
      JOIN lifecycle_files f ON f.id=x.file_id WHERE x.transfer_id=${transferId}`);
  }

  authorize(jobId:number, payload:string|null, active:()=>void) {
    const command = itemCommand.parse(JSON.parse(payload ?? "null"));
    const attempt = command.action === "retire" ? null : command.id;
    const guard = () => {
      active();
      if (!typedGet(this.db, dbSql.selectFrom("jobs").select("id").where("id", "=", jobId).where("type", "=", orderedJobs.acquire)
        .where("acquisition_id", "is", attempt).where("payload_json", "=", payload)
        .where("dedupe_key", "=", itemJobKey(command.id,command.feed)))) throw new Error("Mismatched job acquisition");
    };
    guard();
    return {command,active:guard};
  }

  assertSelection(id:string, part:Selection) {
    this.assertPartPrefix(id,[part],0);
  }

  reservePart(acquisitionId: string, parts: readonly Selection[], position: number, ordered?: OrderedChoice) {
    const {release,transfer} = parts[position]!;
    if (ordered && position === 0) this.jobs.acquisitionParts.start({
      id:ordered.id, owner:ordered.writer, offers:parts.map(part => part.release.id),
    });
    this.store.reserveSource({acquisitionId,release,transfer});
  }

  registerDownload({transfer,release}:Selection, location: DownloadLocation) {
    return this.jobs.transaction(() => new InventoryStore(this.db).registerReservedTransfer(
      transfer.id,transfer.clientId,transfer.nativeId,JSON.stringify(location),release.id));
  }

  confirmPart(acquisitionId:string, {release,transfer}:Selection, position:number, ordered?:OrderedChoice, phase?:"settle-add") {
    this.jobs.acquisitionParts.attachSource({acquisitionId,release,transfer},position,ordered,phase);
  }

  registration(parts:readonly Selection[], ordered:OrderedChoice, confirmed:number) {
    return orderedRegistration<null>({
      writer:ordered.writer,offers:parts.map(part => part.release.id),confirmed,
      read:() => this.jobs.acquisitionParts.get(ordered.id),
      restore:() => null,
      receipt:(_,i) => ({writer:ordered.writer,release:parts[i]!.release.id,transfer:parts[i]!.transfer.id}),
    });
  }

  assertPartPrefix(id: string, parts: readonly Selection[], through: number, ordered?: OrderedChoice, pending = false) {
    if (!Number.isSafeInteger(through) || through < 0 || through >= parts.length)
      throw new Error("Mismatched selection checkpoint");
    const identities = parts.map(({release:r,transfer:t}) => [t.id,t.clientId,t.nativeId,r.id,r.provider,r.externalId]);
    const rows = typedAll(this.db, sql<{reserved:number;attached:number;paired:number}>`
      SELECT t.id IS NOT NULL AND r.id IS NOT NULL AS reserved,
        x.transfer_id IS NOT NULL AS attached, p.release_id IS NOT NULL AS paired
      FROM json_each(${JSON.stringify(identities)}) i
      LEFT JOIN lifecycle_transfers t ON t.id=i.value->>0 AND t.client_id=i.value->>1 AND t.native_id=i.value->>2
      LEFT JOIN lifecycle_releases r ON r.id=i.value->>3 AND r.provider=i.value->>4 AND r.external_id=i.value->>5
      LEFT JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=${id} AND x.transfer_id=i.value->>0
      LEFT JOIN lifecycle_source_pairs p ON p.acquisition_id=${id} AND p.transfer_id=t.id AND p.release_id=r.id
      ORDER BY i.key`);
    // Only the final confirmation can precede its next (observation) checkpoint.
    const confirmed = pending && !(through === parts.length-1 && rows[through]?.attached) ? through : through+1;
    if (rows.length !== parts.length || !rows[through]?.reserved ||
        rows.some((row,i) => i < confirmed ? !row.paired : row.attached))
      throw new Error("Mismatched selection checkpoint");
    if (ordered) this.registration(parts,ordered,confirmed);
    return confirmed;
  }

  scope({ id, workId, action }: ItemCommand, phase: "acquire" | "reconcile" | "settle-add" = "acquire",
    position?:(itemId:string)=>number): ItemScope {
    const settling = phase === "settle-add";
    if (action === "retire") throw Error("Missing or mismatched acquisition coverage");
    const items = new AttemptStore(this.db).scope(id,{workId,reason:action,settling});
    const members = items.map(({ id,format,policyKey,active,wanted }) => {
      const files = active ? this.files(active,id) : [];
      return { id,format,policyKey,wanted:!!wanted,active,files };
    });
    if (phase === "acquire" && !members.some(item => item.wanted)) throw new Error("Item demand changed");
    return this.ordered({workId,action,items:members},position);
  }

  seedScope(requestId:string,userId:number,position?: (id:string)=>number) {
    const {workId,itemIds} = this.owned(requestId,userId);
    const files = this.store.reuseFiles(itemIds);
    const items = typedAll(this.db, sql<{id:string;format:string;policyKey:string;active:string}>`
      SELECT i.id,i.format,i.policy_key policyKey,p.version_id active FROM lifecycle_items i
      JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active'
      WHERE i.id IN (SELECT value FROM json_each(${JSON.stringify(itemIds)})) AND NOT EXISTS
        (SELECT 1 FROM lifecycle_suspensions WHERE item_id=i.id) ORDER BY i.id`);
    if (items.length!==itemIds.length || new Set(items.map(item=>item.active)).size!==1)
      throw Error("Missing active files or origins");
    return this.ordered({workId,action:"reuse",items:items.map(item=>({...item,wanted:true,files:files.get(item.id)!}))},position);
  }

  private ordered({workId,action,items:members}:ItemScope,position?:(id:string)=>number):ItemScope {
    if (position) {
      const ordered = members.map(item=>({item,index:position(item.id)}));
      if (ordered.some(row=>!Number.isSafeInteger(row.index) || row.index<0) ||
          new Set(ordered.map(row=>row.index)).size!==ordered.length)
        throw new Error("Invalid catalog order");
      return {workId,action,items:ordered.sort((a,b)=>a.index-b.index).map(row=>row.item)};
    }
    return { workId,action,items: members };
  }
}
