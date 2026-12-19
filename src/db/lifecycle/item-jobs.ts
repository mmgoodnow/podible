import type { Database } from "bun:sqlite";
import { dispatchAdmission, planAdmission } from "@podible/engine/demand";
import { AttemptStore, InventoryStore, DemandStore, LifecycleStore, retainedVersionFiles } from "@podible/lifecycle/store";
import { RetirementStore } from "@podible/lifecycle/retirement";
import type { JobStore } from "../job-store";
import type { RetentionRepo } from "../../media/retention-repo";
import { linkJob, relinquishFailed, reservedJobs } from "./job-links";
import type { FileRecord, ItemCommand, ItemScope, Selection, Work } from "../../media/item-family";
import { itemCommand } from "../../media/item-family";

type Jobs = Pick<JobStore,"transaction" | "createJob" | "withdrawWork" | "resumeWriters" | "acquisitionParts">;
type OrderedChoice = {id:string; writer:number};
type Action = ItemCommand["action"];
const jobKey = (id: string) => "item-job:" + id;
const jobType = (reason: string) => reason === "reuse" ? "torrent_reuse" : "item_lifecycle";

/** Job identity and request membership are committed with the lifecycle
 * command. A caller cannot supply a user, file, transfer or attempt ID. */
export class ItemJobs {
  readonly store: LifecycleStore;
  readonly retirement: RetirementStore;
  constructor(private db: Database, private jobs: Jobs, guard: () => void,
    private retention: Pick<RetentionRepo,"restoreRequestedItems">) {
    this.store = new LifecycleStore(db);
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

  assertDownload(acquisitionId:string, part:Selection, location:import("../../media/torrent-client").DownloadLocation) {
    this.assertSelection(acquisitionId,part);
    if (!this.db.query(`SELECT 1 FROM lifecycle_transfers WHERE id=? AND registration_id IS NOT NULL
      AND backend IS NULL AND ownership_tag IS NULL AND offer_key=? AND location_json=?`)
      .get(part.transfer.id,part.release.id,JSON.stringify(location)))
      throw Error("Unverified transfer ownership");
  }

  family(workId: string) {
    const work = this.db.query<{ family: string },[string]>("SELECT family FROM lifecycle_works WHERE id=?").get(workId);
    if (!work) throw new Error("Unknown work");
    return work.family;
  }

  owned(requestId: string, userId: number) {
    return new DemandStore(this.db).owned(requestId,userId);
  }

  private enqueue(workId: string, action: Action, itemIds: string[], reviewAt?: number) {
    const id = crypto.randomUUID();
    if (action !== "retire") this.store.begin({ id, reason: action, itemIds });
    const command: ItemCommand = { v:1, id, workId, action };
    const job = this.jobs.createJob({ type: jobType(action), payload: command, idempotencyKey: jobKey(id),
      nextRunAt: reviewAt === undefined ? undefined : new Date(reviewAt).toISOString() }).id;
    if (action !== "retire") linkJob(this.db,job,id);
    return job;
  }

  private admit(workId:string, action:Action, ids:string[]) {
    const satisfied = new Set(action === "initial" ? ids.filter(id => this.store.item(id).active) : []);
    const candidates = reservedJobs(this.db,ids)
      .filter(({kind,reason}) => kind === jobType(reason) && (action === "initial" ? reason !== "reuse" : reason === action));
    return dispatchAdmission(planAdmission(ids,candidates,satisfied),{
      resume: actions => this.jobs.resumeWriters(actions),
      start: items => {
        relinquishFailed(this.db,candidates,items);
        return this.enqueue(workId,action,items);
      },
    }).primary?.acquisition ?? null;
  }

  request(userId: number, family: string, work: Work) {
    return this.jobs.transaction(() => {
      const { requestId,itemIds } = new DemandStore(this.db).submit({
        ...work, family, userId, source:"direct", mode:"exact",
      },new Date().toISOString());
      this.retention.restoreRequestedItems(itemIds);
      const jobId = this.admit(work.workId,"initial",itemIds);
      return { requestId,jobId };
    });
  }

  change(requestId: string, userId: number, action: "upgrade" | "reuse" | "withdraw") {
    return this.jobs.transaction(() => {
      const { workId,itemIds } = this.owned(requestId,userId);
      if (action !== "withdraw") {
        const jobId = this.admit(workId,action,itemIds);
        return { requestId,jobId };
      }
      const plan = this.store.withdraw(requestId,userId);
      const jobId = this.jobs.withdrawWork(plan,{
        ownership: {
          job: jobType,
          matches(id,payload,reason,key) {
            const command = itemCommand.parse(payload);
            return command.id === id && command.workId === workId && command.action === reason && key === jobKey(id);
          },
        },
        review: at => this.enqueue(workId,"retire",[],at),
      });
      return { requestId,jobId };
    });
  }

  files(versionId: string, itemId: string) {
    return this.versionFiles(versionId,[itemId])[0]!.files;
  }

  versionFiles(versionId: string, items: readonly string[]) {
    const files = new Map(items.map(id => [id,[] as FileRecord[]]));
    const rows = this.db.query<FileRecord & {item_id:string},[string,string]>(`
      SELECT item_id,id,path,size_bytes AS sizeBytes FROM (${retainedVersionFiles})
      WHERE version_id=?2 ORDER BY item_id,sequence`).all(JSON.stringify(items),versionId);
    for (const {item_id,...file} of rows) files.get(item_id)!.push(file);
    return items.map(itemId => ({itemId,files:files.get(itemId)!}));
  }

  registrationFiles(transferId: string) {
    return this.db.query<FileRecord,[string]>(`
      SELECT f.id,f.path,f.size_bytes AS sizeBytes FROM lifecycle_transfer_files x
      JOIN lifecycle_files f ON f.id=x.file_id WHERE x.transfer_id=?`).all(transferId);
  }

  authorize(jobId:number, payload:string|null, active:()=>void) {
    const command = itemCommand.parse(JSON.parse(payload ?? "null"));
    const attempt = command.action === "retire" ? null : command.id;
    const guard = () => {
      active();
      if (!this.db.query(`SELECT 1 FROM jobs WHERE id=? AND type=?
        AND acquisition_id IS ? AND payload_json=? AND dedupe_key=?`)
        .get(jobId,jobType(command.action),attempt,payload,jobKey(command.id))) throw new Error("Mismatched job acquisition");
    };
    guard();
    return {command,active:guard};
  }

  assertSelection(id: string, {release,transfer}: Selection) {
    if (!this.db.query(`
      SELECT 1 FROM lifecycle_source_pairs t JOIN lifecycle_transfers client ON client.id=t.transfer_id
      JOIN lifecycle_releases offer ON offer.id=t.release_id
      WHERE t.acquisition_id=? AND client.id=? AND client.client_id=? AND client.native_id=?
        AND offer.id=? AND offer.provider=? AND offer.external_id=?`)
      .get(id,transfer.id,transfer.clientId,transfer.nativeId,release.id,release.provider,release.externalId))
      throw new Error("Mismatched selection checkpoint");
  }

  reservePart(acquisitionId: string, parts: readonly Selection[], position: number, ordered?: OrderedChoice) {
    const {release,transfer} = parts[position]!;
    if (ordered && position === 0) this.jobs.acquisitionParts.start({
      id:ordered.id, owner:ordered.writer, offers:parts.map(part => part.release.id),
    });
    this.store.reserveSource({acquisitionId,release,transfer});
  }

  registerDownload({transfer,release}:Selection, location: import("../../media/torrent-client").DownloadLocation) {
    return new InventoryStore(this.db).registerReservedTransfer(transfer.id,transfer.clientId,transfer.nativeId,
      JSON.stringify(location),release.id);
  }

  confirmPart(acquisitionId:string, {release,transfer}:Selection, position:number, ordered?:OrderedChoice, phase?:"settle-add") {
    this.store.attach({acquisitionId,release,transfer},phase);
    if (ordered) this.jobs.acquisitionParts.bind({
      ...ordered, position, offer:release.id, release:release.id, transfer:transfer.id,
    });
  }

  assertPartPrefix(id: string, parts: readonly Selection[], through: number, ordered?: OrderedChoice, pending = false) {
    if (!Number.isSafeInteger(through) || through < 0 || through >= parts.length)
      throw new Error("Mismatched selection checkpoint");
    if (pending) {
      const {release,transfer} = parts[through]!;
      if (!this.db.query(`SELECT 1 FROM lifecycle_transfers t, lifecycle_releases r
        WHERE t.id=? AND t.client_id=? AND t.native_id=? AND r.id=? AND r.provider=? AND r.external_id=?`)
        .get(transfer.id,transfer.clientId,transfer.nativeId,release.id,release.provider,release.externalId))
        throw new Error("Mismatched selection checkpoint");
      // Confirmation advances the cursor atomically except on the final part,
      // where the next checkpoint is the download observation.
      const confirmed = through === parts.length - 1 && this.db.query(`SELECT 1 FROM lifecycle_acquisition_transfers
        WHERE acquisition_id=? AND transfer_id=?`).get(id,transfer.id);
      if (!confirmed) through--;
    }
    for (let index = 0; index <= through; index++) this.assertSelection(id,parts[index]!);
    const later = parts.slice(through + 1).map(part => part.transfer.id);
    if (later.length && this.db.query(`SELECT 1 FROM lifecycle_acquisition_transfers
      WHERE acquisition_id=? AND transfer_id IN (SELECT value FROM json_each(?)) LIMIT 1`).get(id,JSON.stringify(later)))
      throw new Error("Mismatched selection checkpoint");
    if (ordered) this.jobs.acquisitionParts.assertPrefix(ordered.id,ordered.writer,
      parts.map(({release,transfer}) => ({release:release.id,transfer:transfer.id})),through);
    return through + 1;
  }

  scope({ id, workId, action }: ItemCommand, phase: "acquire" | "reconcile" | "settle-add" = "acquire",
    position?:(itemId:string)=>number): ItemScope {
    const settling = phase === "settle-add";
    if (settling && this.db.query("SELECT 1 FROM lifecycle_versions WHERE acquisition_id=?").get(id))
      throw new Error("Cannot settle registration after staging");
    const items = this.db.query<{ id:string; workId:string; format:string; policyKey:string; reason:string },[string,string]>(`
      SELECT i.id,i.work_id AS workId,i.format,i.policy_key AS policyKey,a.reason
      FROM lifecycle_acquisition_items m JOIN lifecycle_items i ON i.id=m.item_id
      JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id WHERE m.reserved=1 AND a.id=? AND a.status=? ORDER BY i.id`)
      .all(id,settling ? "cancelled" : "open");
    if (action === "retire" || !items.length || items.some(item => item.workId !== workId || item.reason !== action))
      throw new Error("Missing or mismatched acquisition coverage");
    // Validate before interpreting absent membership as permission to
    // shrink a publication, including when resuming a saved checkpoint.
    const reservation = new AttemptStore(this.db).reservation(id);
    if (reservation.authority !== "request" || reservation.uncertain)
      throw new Error("Incomplete acquisition authorization");
    const reuse = action === "reuse" && phase === "acquire"
      ? this.store.reuseFiles(items.map(item => item.id)) : null;
    const members = items.map(({ id,format,policyKey }) => {
      const { active,claims,evicted } = this.store.item(id);
      const files = reuse?.get(id) ?? (active ? this.files(active,id) : []);
      return { id,format,policyKey,wanted:claims > 0 && !evicted,active,files };
    });
    if (phase === "acquire" && !members.some(item => item.wanted)) throw new Error("Item demand changed");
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
