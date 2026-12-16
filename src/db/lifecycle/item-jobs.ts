import type { Database } from "bun:sqlite";
import { planAdmission, type Writer } from "@podible/engine/demand";
import { AttemptStore, LifecycleStore, retainedVersionFiles } from "@podible/lifecycle/store";
import { RetirementStore } from "@podible/lifecycle/retirement";
import type { JobStore } from "../job-store";
import type { RetentionRepo } from "../../media/retention-repo";
import { linkJob, reservationWriter, reservedJobs } from "./job-links";
import type { FileRecord, ItemCommand, ItemScope, Selection, Work } from "../../media/item-family";
import { itemCommand } from "../../media/item-family";

type Jobs = Pick<JobStore,"transaction" | "createJob" | "withdrawWork" | "resumeWriters" | "acquisitionParts">;
type OrderedChoice = {id:string; writer:number};
type Action = ItemCommand["action"];
export const jobKey = (id: string) => "item-job:" + id;

/** Job identity and request membership are committed with the lifecycle
 * command. A caller cannot supply a user, file, transfer or attempt ID. */
export class ItemJobs {
  readonly store: LifecycleStore;
  readonly retirement: RetirementStore;
  constructor(private db: Database, private jobs: Jobs, guard: () => void,
    private retention: Pick<RetentionRepo,"get" | "request">) {
    this.store = new LifecycleStore(db);
    this.retirement = new RetirementStore(db,guard);
  }

  family(workId: string) {
    const work = this.db.query<{ family: string },[string]>("SELECT family FROM lifecycle_works WHERE id=?").get(workId);
    if (!work) throw new Error("Unknown work");
    return work.family;
  }

  owned(requestId: string, userId: number) {
    const rows = this.db.query<{ workId: string; id: string },[string,number]>(`
      SELECT i.work_id AS workId,i.id FROM lifecycle_demands d JOIN lifecycle_items i ON d.item_id=i.id
      WHERE d.id=? AND d.user_id=? AND d.withdrawn_at IS NULL ORDER BY i.id`).all(requestId,userId);
    const workId = rows[0]?.workId;
    if (!workId || rows.some(row => row.workId !== workId)) throw new Error("Active request not found");
    return { workId, itemIds: rows.map(row => row.id) };
  }

  private enqueue(workId: string, action: Action, itemIds: string[], reviewAt?: number) {
    const id = crypto.randomUUID();
    if (action !== "retire") this.store.begin({ id, reason: action, itemIds });
    const command: ItemCommand = { v:1, id, workId, action };
    const job = this.jobs.createJob({ type: "item_lifecycle", payload: command, idempotencyKey: jobKey(id),
      nextRunAt: reviewAt === undefined ? undefined : new Date(reviewAt).toISOString() }).id;
    if (action !== "retire") linkJob(this.db,job,id);
    return job;
  }

  private open(itemIds: string[]) {
    return reservedJobs(this.db,itemIds).filter(job => job.kind === "item_lifecycle");
  }

  private admit(rows: ReturnType<ItemJobs["open"]>, requested: string[]) {
    const scope = new Set(requested);
    const batches = new Map<number, { job: number; attempt: string; items: string[]; writers: [Writer] }>();
    for (const { jobId, attempt, item } of rows) {
      let batch = batches.get(jobId);
      if (!batch) {
        batch = { job: jobId, attempt, items: [], writers: [reservationWriter(this.db,jobId,attempt)] };
        batches.set(jobId,batch);
      }
      batch.items.push(item);
      // An incumbent satisfies the request, but doesn't resolve an upgrade's
      // interrupted registration or publication.
      if (batch.writers[0].outstanding) scope.add(item);
    }
    const plan = planAdmission([...scope], [...batches.values()]);
    this.jobs.resumeWriters(plan.actions);
    if (!plan.needed.length) return plan;

    const needed = new Set(plan.needed);
    const attempts = new AttemptStore(this.db);
    for (const { attempt, items, writers: [writer] } of batches.values()) {
      const replaced = items.filter(id => needed.has(id));
      if (!replaced.length) continue;
      if (writer.outstanding || (writer.state !== "failed" && writer.state !== "archived"))
        throw new Error("Cannot replace unresolved item writer");
      const reservation = attempts.reservation(attempt);
      if (reservation.authority !== "request" || reservation.uncertain) throw new Error("Incomplete acquisition authorization");
      // A single-track request cannot close the rest of a failed album.
      if (this.db.query(`SELECT 1 FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1
        AND item_id NOT IN (SELECT value FROM json_each(?)) LIMIT 1`).get(attempt,JSON.stringify(replaced)))
        attempts.handoff(attempt,replaced);
      else attempts.finish(attempt,new Date().toISOString());
    }
    return plan;
  }

  request(userId: number, family: string, work: Work) {
    return this.jobs.transaction(() => {
      const itemIds = work.items.map(item => item.id);
      const prior = this.db.query<{ id: string },[number,string]>(`
        SELECT d.id FROM lifecycle_demands d WHERE d.user_id=? AND d.withdrawn_at IS NULL AND d.source='direct'
        GROUP BY d.id HAVING count(*)=json_array_length(?2)
          AND count(*)=sum(d.item_id IN (SELECT value FROM json_each(?2))) LIMIT 1`).get(userId,JSON.stringify(itemIds));
      const requestId = prior?.id ?? crypto.randomUUID();
      if (!prior) this.store.request({ ...work, family, id: requestId, userId });
      if (this.family(work.workId) !== family || this.owned(requestId,userId).workId !== work.workId)
        throw new Error("Conflicting work identity");
      // An explicit request restores presence even when claim membership
      // was already current. Passive extensions must never do this.
      for (const id of itemIds) {
        const key = { namespace: "item", id };
        const intent = this.retention.get(key);
        if (intent?.desiredPresence === "evicted")
          this.retention.request(key, { expectedRevision: intent.revision, reason: "Explicit item request" });
      }
      const missing = itemIds.filter(id => !this.store.item(id).active);
      const { needed, joined } = this.admit(this.open(itemIds).filter(row => row.reason !== "reuse"),missing);
      const jobId = needed.length ? this.enqueue(work.workId,"initial",needed) : joined[0] ?? null;
      return { requestId,jobId };
    });
  }

  change(requestId: string, userId: number, action: "upgrade" | "reuse" | "withdraw") {
    return this.jobs.transaction(() => {
      const { workId,itemIds } = this.owned(requestId,userId);
      if (action !== "withdraw") {
        const { needed, joined } = this.admit(this.open(itemIds).filter(row => row.reason === action),itemIds);
        return { requestId,jobId: needed.length ? this.enqueue(workId,action,needed) : joined[0]! };
      }
      const plan = this.store.withdraw(requestId,userId);
      const jobId = this.jobs.withdrawWork(plan,{
        ownership: {
          job: "item_lifecycle",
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

  assertJob(jobId: number, command: ItemCommand) {
    const attempt = command.action === "retire" ? null : command.id;
    if (!this.db.query("SELECT 1 FROM jobs WHERE id=? AND type='item_lifecycle' AND acquisition_id IS ?")
      .get(jobId,attempt)) throw new Error("Mismatched job acquisition");
  }

  assertSelection(id: string, {release,transfer}: Selection, legacy = false) {
    // Without a decision cursor, independent memberships prove a pair only
    // when there was exactly one release and one transfer.
    if (legacy && this.db.query(`
      SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=?1 AND transfer_id<>?2
      UNION ALL SELECT 1 FROM lifecycle_acquisition_releases WHERE acquisition_id=?1 AND release_id<>?3
      LIMIT 1`).get(id,transfer.id,release.id)) throw new Error("Ambiguous legacy selection");
    if (!this.db.query(`
      SELECT 1 FROM lifecycle_acquisition_transfers t JOIN lifecycle_transfers client ON client.id=t.transfer_id
      JOIN lifecycle_acquisition_releases r USING(acquisition_id) JOIN lifecycle_releases offer ON offer.id=r.release_id
      WHERE t.acquisition_id=? AND client.id=? AND client.client_id=? AND client.native_id=?
        AND offer.id=? AND offer.provider=? AND offer.external_id=?`)
      .get(id,transfer.id,transfer.clientId,transfer.nativeId,release.id,release.provider,release.externalId))
      throw new Error("Mismatched selection checkpoint");
  }

  attachPart(acquisitionId: string, parts: readonly Selection[], position: number, ordered?: OrderedChoice) {
    const {release,transfer} = parts[position]!;
    if (ordered && position === 0) this.jobs.acquisitionParts.start({
      id:ordered.id, owner:ordered.writer, offers:parts.map(part => part.release.id),
    });
    this.store.attach({acquisitionId,release,transfer});
    if (ordered) this.jobs.acquisitionParts.bind({
      ...ordered, position, offer:release.id, release:release.id, transfer:transfer.id,
    });
  }

  assertPartPrefix(id: string, parts: readonly Selection[], through: number, ordered?: OrderedChoice) {
    if (!Number.isSafeInteger(through) || through < 0 || through >= parts.length)
      throw new Error("Mismatched selection checkpoint");
    for (let index = 0; index <= through; index++) this.assertSelection(id,parts[index]!);
    const later = parts.slice(through + 1).map(part => part.transfer.id);
    if (later.length && this.db.query(`SELECT 1 FROM lifecycle_acquisition_transfers
      WHERE acquisition_id=? AND transfer_id IN (SELECT value FROM json_each(?)) LIMIT 1`).get(id,JSON.stringify(later)))
      throw new Error("Mismatched selection checkpoint");
    if (ordered) this.jobs.acquisitionParts.assertPrefix(ordered.id,ordered.writer,
      parts.map(({release,transfer}) => ({release:release.id,transfer:transfer.id})),through);
  }

  scope({ id, workId, action }: ItemCommand, phase: "acquire" | "reconcile" | "settle-add" = "acquire"): ItemScope {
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
    return { workId,action,items: members };
  }
}
