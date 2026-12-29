import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { admit, type AdmissionCommand } from "./lifecycle/admission";
import type { WithdrawalPlan } from "@podible/engine/demand";
import { assertPositiveInt } from "./positive-id";
import { reservedAcquisitions } from "./lifecycle/reservations";
import { AcquisitionParts } from "./lifecycle/parts";
import { consumerManifest } from "@podible/lifecycle/store";
import { bookRegistrationSql } from "./lifecycle/transfer-links";
import { applyWithdrawal, type WithdrawalService } from "./lifecycle/withdraw-operations";
import { bookFormats, requireFamilyIdentity, type BookFormat, type FamilyIdentity } from "@podible/application/formats";
import { reuseFailure } from "@podible/application/reuse-failure";
import { OperationStore, type ScheduleInput } from "./operations";
import { initializeOperations } from "./service-operations";
import { serviceKinds } from "../service-operations";
import type { JobRow, JobStatus, JobType } from "../app-types";
import type { JobWait } from "./job-status";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";

export { initializeOperations };
export type { ScheduleInput };

function publicStatus(status: string): JobStatus {
  if (status === "ready" || status === "waiting") return "queued";
  if (status === "done") return "succeeded";
  if (status === "running" || status === "failed" || status === "cancelled") return status;
  throw Error("Invalid operation status");
}

export class LibraryStore {
  readonly familyIdentities: readonly FamilyIdentity[];
  private readonly operations: OperationStore;

  constructor(private readonly db: Database, private readonly beforeWrite: () => void,
    families: readonly FamilyIdentity[], private readonly initialized = initializeOperations(db)) {
    const names = new Set<string>(), formats = new Set<string>();
    this.familyIdentities = Object.freeze(families.map(identity => {
      const entry = requireFamilyIdentity(identity);
      if (names.has(entry.family) || names.has(entry.storageFamily) || entry.formats.some(format => formats.has(format)))
        throw Error("Unsupported or ambiguous media family");
      names.add(entry.family);
      names.add(entry.storageFamily);
      for (const format of entry.formats) formats.add(format);
      return entry;
    }));
    this.operations = new OperationStore(db,beforeWrite);
  }

  forFamilies(families: readonly FamilyIdentity[]): LibraryStore {
    return new LibraryStore(this.db, this.beforeWrite, families, this.initialized);
  }
  guarded(check: () => void): LibraryStore {
    const parent = this.beforeWrite;
    return new LibraryStore(this.db, () => { parent(); check(); }, this.familyIdentities, this.initialized);
  }
  writeFence(db: Database): () => void {
    if (db !== this.db) throw new Error("Library writes must share the same database connection");
    return this.beforeWrite;
  }
  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }

  admit(command: AdmissionCommand) {
    return this.transaction(() => admit(this.db,command,this));
  }
  acquisitionReceipt(id: string) {
    const row = typedGet(this.db, dbSql.selectFrom("operations").select("receipt")
      .where("id","=","acquisition:"+id).where("kind","=","acquisition"));
    if (!row) throw Error("Missing acquisition operation");
    return row.receipt;
  }
  withdrawWork(plan: WithdrawalPlan, service: WithdrawalService) {
    this.beforeWrite();
    return applyWithdrawal(this.db,this,plan,service);
  }

  schedule(input: ScheduleInput) {
    return this.transaction(() => this.getJob(this.operations.schedule(input))!);
  }
  retry(receipt: number) { return this.control(receipt, "retry"); }
  cancel(receipt: number) { return this.control(receipt, "cancel"); }
  private control(receipt: number, action: "cancel" | "retry") {
    return this.transaction(() => {
      this.operations.control(receipt,action);
      return this.getJob(receipt)!;
    });
  }

  getJobExecution(id: number) {
    return typedGet(this.db, dbSql.selectFrom("operations").select("id as run_id").where("receipt","=",id));
  }
  jobExecutionGeneration(id: number) {
    return typedGet(this.db, dbSql.selectFrom("operations").select("generation").where("receipt","=",id))?.generation ?? null;
  }
  jobDedupeKey(id: number) {
    return typedGet(this.db, dbSql.selectFrom("operations").select("dedupe_key").where("receipt","=",id))?.dedupe_key ?? null;
  }
  getJobStatuses(ids: number[]): Map<number, JobStatus> {
    if (!ids.length) return new Map();
    const rows = typedAll(this.db, sql<{receipt:number;status:string}>`SELECT receipt,status FROM operations
      WHERE receipt IN (SELECT value FROM json_each(${JSON.stringify(ids)}))`);
    return new Map(rows.map(row => [row.receipt,publicStatus(row.status)]));
  }
  getJobStatus(id: number) {
    assertPositiveInt(id);
    const row = typedGet(this.db, dbSql.selectFrom("operations").select("status").where("receipt","=",id));
    return row ? publicStatus(row.status) : null;
  }

  // Project numeric API receipts directly from the same operation snapshot
  // that holds the deadline and retry state. No execution link or fallback.
  private jobQuery(includeAcquisitions = false) {
    const source = dbSql.selectFrom("operations as o").leftJoin("lifecycle_acquisitions as a", join =>
      join.on("o.kind","=","acquisition").on("a.id","=",sql<string>`o.input_json->>'$.acquisitionId'`)
        .on(sql<boolean>`o.id='acquisition:'||a.id`))
      .select([
        "o.receipt as id","o.kind as type","o.release_id","o.max_attempts","o.dedupe_key",
        "o.generation as execution_generation","o.status","o.failure","o.failures","o.due_ms","o.updated_ms",
        sql<string|null>`COALESCE(o.created_at,a.created_at)`.as("created_at"),
        sql<string|null>`COALESCE(o.acquisition_id,a.id)`.as("acquisition_id"),
        sql<number|null>`COALESCE(o.book_id,(SELECT b.id FROM lifecycle_acquisition_items m
          JOIN lifecycle_items i ON i.id=m.item_id JOIN books b ON i.work_id='book:'||b.id
          WHERE m.acquisition_id=a.id AND i.format IN ('audio','ebook')
            AND i.id=i.format||':'||b.id LIMIT 1))`.as("book_id"),
        sql<string|null>`NULLIF(o.input_json,'null')`.as("payload_json"),
      ]).where(eb => eb.or([eb("o.created_at","is not",null), ...(includeAcquisitions ? [eb("o.kind","=","acquisition")] : [])]));
    return dbSql.selectFrom(source.as("j")).selectAll("j").$narrowType<{type:JobRow["type"]}>();
  }
  private jobRows(query = this.jobQuery()): JobRow[] {
    return typedAll(this.db,query).map(({status:raw, failure, failures, updated_ms, due_ms, created_at, ...row}) => {
      const status = publicStatus(raw);
      const updated_at = new Date(updated_ms).toISOString();
      return {...row,status,error:failure,updated_at,created_at:created_at ?? updated_at,
        attempt_count:failures + Number(raw==="running" || raw==="done" || raw==="waiting"),
        next_run_at:status==="queued" && (raw==="waiting" || due_ms > updated_ms) ? new Date(due_ms).toISOString() : null};
    });
  }
  healthStatuses() {
    return typedAll(this.db,dbSql.selectFrom("operations").select("status").where("created_at","is not",null))
      .map(row=>({status:publicStatus(row.status)}));
  }
  getJob(id: number): JobRow | null {
    assertPositiveInt(id);
    return this.jobRows(this.jobQuery(true).where("j.id","=",id))[0] ?? null;
  }
  getJobs(ids: number[]): Map<number, JobRow> {
    if (!ids.length) return new Map();
    return new Map(this.jobRows(this.jobQuery(true).where(sql<boolean>`j.id IN (SELECT value FROM json_each(${JSON.stringify(ids)}))`))
      .map(job => [job.id, job]));
  }
  listExecutionJobs(): JobRow[] {
    return this.jobRows(this.jobQuery().where("j.type","in",serviceKinds).where("j.status","!=","done").orderBy("j.id"));
  }
  listActivityJobs(): JobRow[] {
    return this.jobRows(this.jobQuery(true).where(eb => eb.or([
      eb("j.type","in",[...serviceKinds,"acquisition"]),
      eb.and([eb("j.type","=","torrent_reuse"),eb("j.status","=","failed")]),
    ]))
      .where("j.status","in",["ready","running","waiting","failed"]).orderBy("j.id"));
  }
  pendingJobs() {
    return this.listActivityJobs().filter(job => job.status === "queued" || job.status === "running");
  }
  listRecentJobs(limit = 25): JobRow[] {
    return this.jobRows(this.jobQuery(true).orderBy("j.id", "desc").limit(Math.max(1, Math.trunc(limit))));
  }
  listJobsByType(type: JobRow["type"]): JobRow[] {
    return this.jobRows(this.jobQuery().where("j.type", "=", type).orderBy("j.id", "desc"));
  }
  latestJobByType(type: JobRow["type"]): JobRow | null {
    return this.jobRows(this.jobQuery().where("j.type", "=", type).orderBy("j.id", "desc").limit(1))[0] ?? null;
  }
  latestJobByDedupePrefix(type: JobType, prefix: string): JobRow | null {
    return this.jobRows(this.jobQuery().where("j.type", "=", type).where("j.book_id", "is", null)
      .where("j.release_id", "is", null).where(sql<boolean>`substr(j.dedupe_key,1,${prefix.length}) = ${prefix}`)
      .where(eb => eb.or([eb("j.payload_json", "is", null), eb("j.payload_json", "=", "{}")]))
      .orderBy("j.id", "desc").limit(1))[0] ?? null;
  }
  findQueuedOrRunningJobByManifestation(type: JobType, id: number) {
    return this.jobRows(this.jobQuery().where("j.type","=",type)
      .where("j.status","in",["ready","running","waiting"])
      .where(sql<boolean>`CAST(json_extract(j.payload_json,'$.manifestationId') AS INTEGER)=${id}`)
      .orderBy("j.id","desc").limit(1))[0] ?? null;
  }
  get acquisitionParts() { return new AcquisitionParts(this.db,this.beforeWrite); }
  activeBookDownloads(scope?: number | number[]) {
    return typedAll(this.db, sql<{
      job_id:number; release_id:number; book_id:number; media_type:BookFormat; info_hash:string; registration_id:number;
      placement:string|null;
    }>`SELECT o.receipt AS job_id,b.id AS release_id,b.book_id,b.media_type,b.info_hash,t.registration_id,
      CASE WHEN t.backend IS NULL AND t.root_path IS NULL AND t.root_token IS NULL
        AND t.native_id=b.info_hash AND t.id='torrent:'||t.client_id||':'||t.native_id
        AND t.consumer_manifest=${sql.raw(consumerManifest)} AND t.location_json->>'$.rootId'='books'
        AND EXISTS (SELECT 1 FROM ${sql.raw(bookRegistrationSql())} c
          WHERE c.torrent_id=t.registration_id AND c.book_id=b.book_id AND c.consumers_complete
            AND b.id IN (SELECT value FROM json_each(c.release_ids)))
      THEN (SELECT e.event->>'$.receipt.result.value.placement' FROM lifecycle_engine_events e
        WHERE e.acquisition_id=a.id AND e.event->>'$.receipt.result.kind'='transfer'
          AND e.event->>'$.receipt.result.value.id'=t.id AND e.event->>'$.receipt.result.value.release'=t.offer_key
          AND e.event->>'$.receipt.result.value.authority'='managed'
          AND e.event->>'$.receipt.result.value.protection'='isolated-writes'
          AND e.event->>'$.receipt.result.value.placement.client'=t.client_id
          AND e.event->>'$.receipt.result.value.placement.target'=t.location_json->>'$.relativePath'
        ORDER BY e.turn DESC LIMIT 1) END AS placement
      FROM lifecycle_acquisitions a
      JOIN operations o ON o.id='acquisition:'||a.id AND o.kind='acquisition'
        AND o.input_json->>'$.acquisitionId'=a.id
      JOIN lifecycle_source_pairs p ON p.acquisition_id=a.id
      JOIN lifecycle_release_sources s ON s.acquisition_id=p.acquisition_id AND s.release_id=p.release_id
      JOIN book_offers b ON 'book:'||b.id=p.release_id AND b.info_hash IS NOT NULL
      JOIN lifecycle_transfers t ON t.id=p.transfer_id
      WHERE a.status='open' AND a.authority<>'unknown' AND o.status IN ('ready','waiting','running')
        AND s.phase IN ('snatched','downloading') AND t.registration_id IS NOT NULL
        AND ${scope === undefined ? sql`1` : typeof scope === "number" ? sql`b.book_id=${scope}` :
          sql`o.receipt IN (SELECT value FROM json_each(${JSON.stringify(scope)}))`}
      ORDER BY o.receipt DESC,b.id,t.registration_id`);
  }
  bookReservations(bookId: number, formats: readonly BookFormat[]) {
    const keys = new Map(formats.map(format=>[format+":"+bookId,format]));
    return reservedAcquisitions(this.db,[...keys.keys()]).filter(row=>row.occupied && row.items.length)
      .map(({owner,items,specific})=>({acquisition:owner.id,items:items.map(id=>keys.get(id)!),specific}));
  }
  hasEditionWork(id:number) {
    return !!typedGet(this.db,sql`SELECT 1 FROM operations o
      WHERE o.status IN ('ready','running','waiting','failed') AND (
        (o.status<>'failed' AND o.kind NOT IN ('download','import') AND CAST(o.input_json->>'$.manifestationId' AS INTEGER)=${id})
        OR (o.kind<>'download' AND EXISTS(SELECT 1 FROM lifecycle_contributions d
          WHERE d.job_id=o.receipt AND d.version_id=${"book:"+id}))) LIMIT 1`);
  }
  latestDiscovery(bookId:number, policy:string) {
    return typedGet(this.db, this.discoveries().select("o.receipt")
      .where(sql<boolean>`a.decision_json->>'$.bookId'=${bookId} AND a.decision_json->>'$.policy'=${policy}`)
      .orderBy("o.receipt","desc").limit(1))?.receipt ?? null;
  }
  private discoveries() {
    return dbSql.selectFrom("operations as o").innerJoin("lifecycle_acquisitions as a", join =>
      join.on(sql<boolean>`(o.kind='acquisition' AND o.id='acquisition:'||a.id AND o.input_json->>'$.acquisitionId'=a.id)
        OR (o.kind='acquire' AND a.id=o.acquisition_id AND a.id='discovery:'||o.receipt
          AND o.book_id=a.decision_json->>'$.bookId')`))
      .where("a.id","like","discovery:%")
      .where(sql<boolean>`EXISTS (SELECT 1 FROM lifecycle_acquisition_items m JOIN lifecycle_items i ON i.id=m.item_id
        WHERE m.acquisition_id=a.id AND i.work_id='book:'||(a.decision_json->>'$.bookId') AND i.format='audio')`);
  }
  discoveryProgress(receipt:number) {
    const row = typedGet(this.db, this.discoveries().where("o.receipt","=",receipt)
      .select(["o.status", sql<number>`EXISTS (SELECT 1 FROM lifecycle_source_pairs p
        WHERE p.acquisition_id=a.id)`.as("transferring"),
        sql<string|null>`o.state_json->>'$.wake'`.as("wake")]));
    if (!row) throw Error("Missing discovery operation");
    return { status:publicStatus(row.status), transferring:!!row.transferring,
      waitingForRetry:row.status === "waiting" && row.wake === "retry" };
  }
  discoveryDecision(job:number) {
    const row = typedGet(this.db, this.discoveries()
      .select("a.decision_json as value").where("o.receipt", "=", job)
      .where("a.decision_json", "is not", null)
      .$narrowType<{ value: string }>());
    if (!row) throw Error("Missing discovery decision");
    return JSON.parse(row.value) as unknown;
  }
  readBookActivity(bookId: number) {
    const jobs = this.jobRows(this.jobQuery(true).where("j.book_id", "=", bookId)
      .where("j.type", "in", ["acquisition", "acquire", "import", "local_files"]).orderBy("j.id", "desc").limit(12));
    const active = this.bookReservations(bookId, bookFormats);
    const activeDownload = active.length > 0 && !!typedGet(this.db, sql`
      SELECT 1 FROM lifecycle_source_pairs p
      JOIN lifecycle_release_sources s USING(acquisition_id,release_id)
      JOIN lifecycle_transfers t ON t.id=p.transfer_id
      WHERE p.acquisition_id IN (SELECT value FROM json_each(${JSON.stringify(active.map(row => row.acquisition))}))
        AND s.phase IN ('snatched','downloading') AND t.registration_id IS NOT NULL
      LIMIT 1`);
    return { jobs, activeAcquisition:active.length > 0, activeDownload };
  }
  jobWaits(ids: number[]) {
    const waits = new Map<number,JobWait[]>();
    if (!ids.length) return waits;
    if (ids.length > 100 || ids.some(id => !Number.isSafeInteger(id) || id < 1)) throw Error("Invalid wait observation request");
    const rows = typedAll(this.db, sql<{receipt:number;media:BookFormat}>`SELECT o.receipt,i.format AS media
      FROM operations o JOIN lifecycle_acquisition_items m ON m.acquisition_id=o.input_json->>'$.acquisitionId'
      JOIN lifecycle_items i ON i.id=m.item_id
      WHERE o.receipt IN (SELECT value FROM json_each(${JSON.stringify(ids)}))
      AND o.status='waiting' AND o.kind='acquisition' AND m.reserved=1 AND i.format IN ('audio','ebook')`);
    for (const row of rows) waits.set(row.receipt,[{reason:"provider-search",media:row.media}]);
    return waits;
  }
  activityReuseFailure(receipt: number) {
    const row = typedGet(this.db, dbSql.selectFrom("operations").select(["stage","failure","state_json"])
      .where("receipt","=",receipt).where("kind","=","torrent_reuse").where("status","=","failed"));
    if (!row) return null;
    return row.stage === "archived" ? JSON.parse(row.state_json ?? "null") : reuseFailure(row.failure);
  }
}
