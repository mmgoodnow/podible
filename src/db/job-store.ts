import { admit, type AdmissionCommand } from "./lifecycle/admission";
import { sourceOrigin, SourceStore } from "@podible/lifecycle/contributions";
import type { Database } from "bun:sqlite";
import type { Resume, WithdrawalPlan } from "@podible/engine/demand";
import { AttemptStore } from "@podible/lifecycle/store";
import { assertPositiveInt } from "./positive-id";
import { dbSql, typedGet } from "./typed";
import { ensureJob, linkJob } from "./job-records";
import { operationId, operationJobs } from "./operation-jobs";
import { handoff, pendingRegistration } from "./lifecycle/job-links";
import { AcquisitionParts } from "./lifecycle/parts";
import { assignDestination, splitDestination } from "./lifecycle/writer-destinations";
import { applyWithdrawal, type WithdrawalService } from "./lifecycle/withdrawal";
import { bookDownloads, reviewProducer } from "./lifecycle/book-attempts";
import { assertDiscovery, attachedSources, bookSelection, bookWriters, bookScope, retryReservation,
  selectedSources } from "./lifecycle/discovery";
import { itemCommand } from "../media/item-family";
import { bookJobs, type BookFormat } from "../media/formats";
import { candidateHistory } from "./lifecycle/decisions";
import type { RejectionReason } from "@podible/engine/acquisition";
import { OperationStore } from "./operations";
import type { JobWait } from "./job-status";
import { isOperationJob, jobPolicy } from "../job-types";
import { nowIso } from "../db";
import type { JobRow, JobStatus, JobType } from "../app-types";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";

export type CreateJobInput = {
  type: JobType;
  previousJobId?: number;
  reviewAssetIds?: number[];
  status?: JobStatus;
  bookId?: number | null;
  releaseId?: number | null;
  payload?: unknown;
  maxAttempts?: number;
  nextRunAt?: string | null;
  idempotencyKey?: string;
};

// Only installation creates the marker. Missing evidence is not an empty queue.
export function initializeJobs(db: Database, extra?: Parameters<typeof operationJobs>[2]) {
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='operation_cutover'").get())
    throw new Error("Unconverted jobs: missing operation cutover marker");
  const rows = db.query<{version:number}, []>("SELECT version FROM operation_cutover").all();
  if (rows.length !== 1 || rows[0]?.version !== 1) throw new Error("Invalid operation cutover");
  return operationJobs(db, new OperationStore(db, () => {}), extra);
}

export class JobStore {
  get acquisitionParts() {
    return new AcquisitionParts(this.db,this.beforeWrite);
  }

  constructor(protected readonly db: Database, protected readonly beforeWrite: () => void,
    protected readonly lifecycle = initializeJobs(db)) {}

  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }

  candidateHistory(jobId: number, acquisitionId: string, itemId?: string) {
    return candidateHistory(this.db,this.beforeWrite,jobId,acquisitionId,itemId);
  }

  linkContinuation(previous: number, next: number) {
    this.beforeWrite();
    handoff(this.db,previous,next);
  }

  recordTransferRejection(job: JobRow, itemId: string, reason: RejectionReason, action: "next"|"stop") {
    if (!this.db.inTransaction || job.type !== bookJobs.import || !job.release_id)
      throw new Error("Transfer rejection requires a bound import transaction");
    this.beforeWrite();
    const id = this.boundAcquisition(job);
    const attempts = new AttemptStore(this.db);
    attempts.authority(id);
    attempts.rejectAttached(id,{releaseId:id,jobId:job.id,reason,action},nowIso(),itemId);
  }

  protected retireBookJobs(bookId: number) {
    new OperationStore(this.db, this.beforeWrite).retireBookJobs(bookId);
  }

  pendingJobs() {
    return this.listActivityJobs().filter(job => job.status === "queued" || job.status === "running");
  }

  getJobExecution(jobId: number) {
    return typedGet(this.db, dbSql.selectFrom("job_executions").select(["run_id","owner_token"]).where("job_id","=",jobId));
  }
  jobExecutionGeneration(jobId: number) {
    return typedGet(this.db, dbSql.selectFrom("jobs").select("execution_generation").where("id","=",jobId))?.execution_generation ?? null;
  }
  jobWaits(jobIds: number[]) {
    const result = new Map<number, JobWait[]>();
    if (!jobIds.length || !this.lifecycle.reader?.waits) return result;
    if (jobIds.length > 100 || jobIds.some(id => !Number.isSafeInteger(id) || id < 1)) throw new Error("Invalid job wait observation request");
    const rows = this.db.query(`SELECT job_id,run_id FROM job_executions WHERE job_id IN (${jobIds.map(() => "?").join(",")})`)
      .all(...jobIds) as { job_id: number; run_id: string }[];
    const observed = this.lifecycle.reader.waits(rows.map(row => row.run_id));
    for (const row of rows) if (observed.has(row.run_id)) result.set(row.job_id, observed.get(row.run_id)!);
    return result;
  }
  listExecutionJobs(): JobRow[] {
    return this.jobRows("ORDER BY j.id").filter((job) => isOperationJob(job.type) && job.status !== "succeeded");
  }
  listActivityJobs(): JobRow[] {
    const reader = this.lifecycle.reader;
    const relevant = (job: JobRow) => isOperationJob(job.type) && job.status !== "succeeded" && job.status !== "cancelled";
    if (!reader?.activityJobIds)
      return this.listExecutionJobs().filter(relevant);
    const ids = reader.activityJobIds(this.db.filename);
    const jobs: JobRow[] = [];
    for (let offset = 0; offset < ids.length; offset += 500) {
      const batch = ids.slice(offset, offset + 500);
      jobs.push(...this.jobRows(`WHERE j.id IN (${batch.map(() => "?").join(",")}) ORDER BY j.id`, batch).filter(relevant));
    }
    return jobs;
  }
  activityReuseFailure(jobId: number) {
    const link = this.getJobExecution(jobId);
    return link ? this.lifecycle.reader?.activityReuseFailure?.(link.run_id) ?? null : null;
  }
  getJobStatuses(ids: number[]): Map<number, JobStatus> {
    if (!ids.length) return new Map();
    const encoded = JSON.stringify(ids);
    const reader = this.lifecycle.reader;
    const rows = this.db.query<{ id: number; run_id: string | null }, [string]>(`SELECT j.id,e.run_id
      FROM json_each(?) ids JOIN jobs j ON j.id=ids.value LEFT JOIN job_executions e ON e.job_id=j.id`).all(encoded);
    const runs = rows.flatMap(row => row.run_id ? [row.run_id] : []);
    const statuses = reader.readStatuses?.(runs) ?? new Map([...reader.read(runs)].map(([run, job]) => [run, job.status]));
    return new Map(rows.map(row => {
      const status = row.run_id ? statuses.get(row.run_id) : "queued";
      if (!status) throw new Error(`Missing execution ${row.run_id} for job ${row.id}`);
      return [row.id, status];
    }));
  }
  admit(command:AdmissionCommand) {
    return this.transaction(()=>admit(this.db,command,this));
  }

  createJob(input: CreateJobInput): JobRow {
    if (!isOperationJob(input.type)) throw new Error("Unknown executable job type");
    if (input.status && input.status !== "queued")
      throw new Error("New jobs must be enqueued, not assigned an execution status");
    if (input.type === "movie_acquire" || input.type === "tv_acquire")
      throw new Error("Video acquisition jobs require admission");
    if (input.type === "item_lifecycle") {
      const command = itemCommand.safeParse(input.payload);
      if (!command.success || command.data.action !== "retire" || !this.db.inTransaction ||
          input.idempotencyKey !== "item-job:" + command.data.id || !input.nextRunAt ||
          input.releaseId != null || input.bookId != null)
        throw new Error("Item acquisition jobs require admission");
    }
    if (input.type === "torrent_reuse" && itemCommand.safeParse(input.payload).success)
      throw new Error("Selected reuse jobs require admission");
    return this.transaction(() => {
      if (input.type === bookJobs.acquire && input.bookId != null && input.releaseId == null) {
        const formats = bookScope(JSON.stringify(input.payload) ?? null).media;
        const receipt = admit(this.db,{kind:"book",bookId:input.bookId,formats,job:input,
          commandId:input.idempotencyKey && "book-job:"+input.idempotencyKey},this);
        return this.getJob(receipt.primary!.acquisition.jobId)!;
      }
      const now = nowIso();
      const destination = input.releaseId && input.type === bookJobs.import ? splitDestination(input.payload) : null;
      const payload = destination?.options ?? input.payload;
      const row = ensureJob(this.db, input, payload, now);
      if (input.releaseId != null) linkJob(this.db,row.id,sourceOrigin(this.db,"book:"+input.releaseId).acquisition_id);
      if (!this.getJobExecution(row.id)) {
        if (destination && !assignDestination(this.db,row.id,destination.grant))
          throw new Error("Cannot assign writer destination");
        this.enqueueExecution(row.id,input);
      }
      return this.getJob(row.id)!;
    });
  }

  enqueueExecution(id:number,input:CreateJobInput) {
    if (!this.db.inTransaction) throw Error("Job scheduling requires a transaction");
    if (input.previousJobId !== undefined) {
      const previous = this.getJob(input.previousJobId);
      if (input.type !== bookJobs.acquire || previous?.type !== bookJobs.import || previous.book_id !== input.bookId)
        throw new Error("Recovery requires an import for the same book");
      this.linkContinuation(previous.id,id);
    }
    if (input.reviewAssetIds?.length) {
      const producer = reviewProducer(this.db,id,input.reviewAssetIds);
      if (producer) this.linkContinuation(producer,id);
    }
    this.lifecycle.control(id, "enqueue", input.nextRunAt);
  }

  latestDiscovery(bookId:number, policy:string) {
    return this.db.query<{id:number},[number,string]>(`
      SELECT j.id FROM jobs j JOIN lifecycle_acquisitions a ON j.acquisition_id=a.id
      WHERE j.book_id=? AND j.type='acquire' AND a.id='discovery:'||j.id
        AND a.decision_json ->> '$.policy'=? ORDER BY j.id DESC LIMIT 1`).get(bookId,policy)?.id ?? null;
  }

  discoveryDecision(job:number) {
    const row = this.db.query<{value:string},[number]>(`
      SELECT a.decision_json AS value FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
      WHERE j.id=? AND j.type='acquire' AND a.id='discovery:'||j.id AND a.decision_json IS NOT NULL
        AND j.book_id=a.decision_json ->> '$.bookId'`).get(job);
    if (!row) throw Error("Missing discovery decision");
    return JSON.parse(row.value) as unknown;
  }

  saveDiscoveryDecision(job:number, decision:unknown) {
    this.transaction(()=>new AttemptStore(this.db).saveDecision("discovery:"+job,JSON.stringify(decision)));
  }

  bookReservations(bookId: number, formats: readonly BookFormat[]) {
    return bookWriters(this.db,bookId,formats).filter(row => row.items.length).map(({job,items,specific}) => ({job,items,specific}));
  }

  protected hasEditionWork(id:number) {
    if (this.jobRows(
      "JOIN lifecycle_contributions d ON d.job_id=j.id WHERE j.type<>'download' AND d.version_id=?",["book:"+id]
    ).some(job => job.status === "queued" || job.status === "running" || job.status === "failed")) return true;
    const other = "j.type NOT IN ('download','import') AND ";
    return this.jobRows("WHERE " + other + "json_valid(j.payload_json) AND CAST(json_extract(j.payload_json, '$.manifestationId') AS INTEGER) = ?",[id])
      .some(job => job.status === "queued" || job.status === "running");
  }

  // Query live item membership, never the requester who happened to queue the job.
  reservationWanted(jobId: number, item: string) {
    const attempt = this.db.query<{ id: string }, [number]>(`
      SELECT a.id FROM lifecycle_acquisitions a JOIN jobs j ON j.acquisition_id=a.id
      WHERE j.id=? AND a.status='open'`).get(jobId);
    if (!attempt) throw new Error("Missing open acquisition for job");
    return new AttemptStore(this.db).wanted(attempt.id).includes(item);
  }

  assertBookReservation(job: JobRow, settling = false) {
    if (job.book_id === null) throw new Error("Missing book search identity");
    return assertDiscovery(this.db, { ...job, book_id:job.book_id },settling);
  }

  findQueuedOrRunningJobByManifestation(type: JobType, manifestationId: number): JobRow | null {
    const rows = this.listJobsByType(type).filter((job) => job.status === "queued" || job.status === "running");
    for (const row of rows) {
      try {
        const payload = row.payload_json ? (JSON.parse(row.payload_json) as Record<string, unknown>) : {};
        if (Number(payload.manifestationId) === manifestationId) return row;
      } catch {
        // ignore malformed payloads
      }
    }
    return null;
  }

  protected jobRows(suffix = "", params: Array<string | number | null> = []): JobRow[] {
    const rows = this.db
      .query(`SELECT j.*, e.run_id FROM jobs j LEFT JOIN job_executions e ON e.job_id=j.id ${suffix}`)
      .all(...params) as Array<JobRow & { run_id: string | null }>;
    const reader = this.lifecycle.reader;
    const lifecycle = reader.read(rows.flatMap((row) => (row.run_id ? [row.run_id] : [])));
    return rows.map(({ run_id, ...row }) => {
      if (run_id && !lifecycle.has(run_id)) throw new Error(`Missing execution ${run_id} for job ${row.id}`);
      return {
        ...row,
        ...(run_id
          ? lifecycle.get(run_id)!
          : { status: "queued" as const, error: null, attempt_count: 0, next_run_at: null, updated_at: row.created_at })
      };
    });
  }
  getJob(jobId: number): JobRow | null {
    assertPositiveInt(jobId);
    return this.jobRows("WHERE j.id = ?", [jobId])[0] ?? null;
  }
  getJobs(ids: number[]): Map<number, JobRow> {
    if (!ids.length) return new Map();
    return new Map(this.jobRows("WHERE j.id IN (SELECT value FROM json_each(?))", [JSON.stringify(ids)])
      .map(job => [job.id, job]));
  }
  /** Fresh execution fence, without reading payloads, step attempts or history. */
  getJobStatus(jobId: number): JobStatus | null {
    assertPositiveInt(jobId);
    const row = this.db.query(`SELECT e.run_id FROM jobs j LEFT JOIN job_executions e ON e.job_id=j.id WHERE j.id=?`)
      .get(jobId) as { run_id: string | null } | null;
    if (!row) return null;
    const reader = this.lifecycle.reader;
    if (!row.run_id) return "queued";
    const status = reader.readStatus ? reader.readStatus(row.run_id) : reader.read([row.run_id]).get(row.run_id)?.status;
    if (!status) throw new Error(`Missing execution ${row.run_id} for job ${jobId}`);
    return status;
  }
  latestSelection(bookId:number, id:string) {
    return this.jobRows("WHERE j.book_id=? AND j.type='acquire' AND json_extract(j.payload_json,'$.fixedSelection')=? ORDER BY j.id DESC LIMIT 1",[bookId,id])[0];
  }
  listJobsByType(type: JobRow["type"]): JobRow[] {
    return this.jobRows("WHERE j.type = ? ORDER BY j.id DESC", [type]);
  }
  private activeBookJobs(scope: number | number[]) {
    const jobs = this.db.query<{id:number},[number|string]>(`SELECT id FROM jobs
      WHERE type='acquire' AND ${typeof scope === "number" ? "book_id=?" : "id IN (SELECT value FROM json_each(?))"}`)
      .all(typeof scope === "number" ? scope : JSON.stringify(scope));
    const statuses = this.getJobStatuses(jobs.map(row => row.id));
    return jobs.filter(row => ["queued","running"].includes(statuses.get(row.id) ?? ""));
  }
  activeBookDownloads(scope: number | number[]) {
    return this.pendingDownloads(this.activeBookJobs(scope).map(row => row.id));
  }
  private pendingDownloads(ids: number[]) {
    if (!ids.length) return [];
    const filters = new Map<number,ReturnType<typeof selectedSources>>();
    return bookDownloads(this.db,ids).filter(row => {
      if (!row.current || (row.release_status !== "snatched" && row.release_status !== "downloading")) return false;
      let selected = filters.get(row.job_id);
      if (!selected) {
        selected = selectedSources(this.selectionState(row.job_id),row.book_id);
        filters.set(row.job_id,selected);
      }
      return selected(row);
    });
  }
  readBookActivity(bookId: number) {
    const jobs = this.jobRows("WHERE j.book_id=? AND j.type IN ('acquire','import') ORDER BY j.id DESC LIMIT 12", [bookId]);
    const active = this.activeBookJobs(bookId);
    const downloads = this.pendingDownloads(active.map(row => row.id)).filter(row => row.registration_id !== null);
    return { jobs, activeAcquisition:active.length > 0,
      activeDownload:downloads.length > 0 };
  }
  listReleaseDownloadJobs(releaseId: number): JobRow[] {
    return this.jobRows(`WHERE (j.release_id=? AND j.type='download') OR
      (j.type='acquire' AND j.acquisition_id='discovery:'||j.id AND EXISTS (
        SELECT 1 FROM lifecycle_contributions d WHERE d.job_id=j.id AND d.release_id=?))
      ORDER BY j.id DESC`, [releaseId,"book:"+releaseId]);
  }
  private boundAcquisition(job:JobRow) {
    const row = this.db.query<{id:string},[number,string,number|null,number|null]>(`
      SELECT acquisition_id AS id FROM jobs WHERE id=? AND type=? AND book_id IS ? AND release_id IS ?
        AND acquisition_id IS NOT NULL`).get(job.id,job.type,job.book_id,job.release_id);
    if (!row || (job.release_id !== null && row.id !== sourceOrigin(this.db,"book:"+job.release_id).acquisition_id))
      throw new Error("Missing acquisition authorization for job");
    return row.id;
  }
  jobAuthority(job:JobRow) {
    return new AttemptStore(this.db).authority(this.boundAcquisition(job));
  }
  requiresRequest(job:JobRow) {
    const authority = this.jobAuthority(job);
    return authority !== "independent" && authority !== "both";
  }
  authorizeBookSource(job:JobRow, releaseId:number) {
    if (!this.db.inTransaction || job.type !== bookJobs.acquire || this.boundAcquisition(job) !== "discovery:"+job.id ||
        !this.acquisitionParts.source(job,releaseId)) throw new Error("Invalid book source");
    const authority = this.jobAuthority(job);
    if (authority === "unknown") throw new Error("Missing acquisition authorization");
    new SourceStore(this.db).authorize("book:"+releaseId,authority === "request" ? "request" : "independent");
  }

  // A release can be reopened by a different selection. Its transfer authority
  // protects the client, but only this writer's grant can keep the choice alive.
  private manualSource(job:JobRow, releaseId:number) {
    const source = this.acquisitionParts.source(job,releaseId);
    if (!source) return null;
    const row = bookDownloads(this.db,job.id,source.contributionId)[0];
    if (!row?.current || row.release_id !== releaseId || row.release_status === "cancelled" ||
        row.release_status === "failed" || !row.registration_id) return null;
    return {source,row,reference:JSON.stringify([job.id,this.jobExecutionGeneration(job.id),source.contributionId,releaseId,
      source.manifestationId,source.part,source.transfer,row.registration_id])};
  }

  private selectionState(jobId:number) {
    const link = this.getJobExecution(jobId);
    const op = link && new OperationStore(this.db,this.beforeWrite).get(link.run_id);
    return op ? bookSelection(op.stage,op.state_json) : null;
  }

  manuallyJoined(jobId:number, bookId:number, media:BookFormat) {
    const job = this.getJob(jobId);
    if (!job || job.type !== bookJobs.acquire || job.book_id !== bookId) return false;
    const parts = attachedSources(this.selectionState(jobId),bookId);
    if (!parts.length) return false;
    const item = media+":"+bookId;
    const receipt = this.db.query("SELECT 1 FROM lifecycle_events WHERE item_id=? AND event='manual-join' AND reference=?");
    return parts.every(({release,part,hash,registration},position) => {
      const current = this.manualSource(job,release);
      if (!current || current.row.media_type !== media || current.row.registration_id !== registration ||
          current.source.part !== part || current.source.infoHash !== hash || !receipt.get(item,current.reference)) return false;
      const authority = sourceOrigin(this.db,"book:"+release).authority;
      if (authority !== "both" && authority !== "independent") return false;
      if (current.source.sequenceInManifestation !== position) return false;
      const choice = this.acquisitionParts.get("book:"+current.source.manifestationId);
      if (!choice) return parts.length === 1;
      return choice.owner === job.id && choice.slots.length === parts.length &&
        choice.slots.every((slot,i) => slot.writer === job.id && slot.release === "book:"+parts[i]?.release);
    });
  }

  // A direct choice joining a background download grants independent
  // permission to finish. Never revoke it when an automatic search joins.
  authorizeDownload(jobId: number, releaseId: number) {
    this.transaction(() => {
      const job = this.getJob(jobId);
      if (!job || job.type !== bookJobs.acquire || job.status === "cancelled" || job.status === "succeeded")
        throw new Error("Invalid download authorization");
      this.assertBookReservation(job);
      const current = this.manualSource(job,releaseId);
      if (!current || !selectedSources(this.selectionState(jobId),job.book_id)(current.row))
        throw new Error("Invalid download authorization");
      new AttemptStore(this.db).joinTransfer(this.boundAcquisition(job),"book:"+releaseId,
        current.row.media_type+":"+job.book_id,current.reference,nowIso());
    });
  }
  latestJobByType(type: JobRow["type"]): JobRow | null {
    return this.jobRows("WHERE j.type = ? ORDER BY j.id DESC LIMIT 1", [type])[0] ?? null;
  }
  latestJobByDedupePrefix(type: JobType, prefix: string): JobRow | null {
    return this.jobRows("WHERE j.type = ? AND substr(j.dedupe_key,1,?) = ? AND j.book_id IS NULL AND j.release_id IS NULL AND (j.payload_json IS NULL OR j.payload_json='{}') ORDER BY j.id DESC LIMIT 1",
      [type, prefix.length, prefix])[0] ?? null;
  }
  reuseBinding(job: JobRow) {
    return this.db.query<{ attempt: string | null; workId: string | null }, [number,string|null]>(`
      SELECT j.acquisition_id AS attempt, (
        SELECT min(i.work_id) FROM lifecycle_acquisitions a
        JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id
        JOIN lifecycle_items i ON i.id=m.item_id
        WHERE a.id=j.acquisition_id AND a.reason='reuse' AND m.reserved=1
        HAVING count(DISTINCT i.work_id)=1
      ) AS workId FROM jobs j WHERE j.id=? AND j.type='torrent_reuse' AND j.payload_json=?`)
      .get(job.id,job.payload_json);
  }
  jobDedupeKey(jobId: number): string | null {
    return (this.db.query("SELECT dedupe_key FROM jobs WHERE id=?").get(jobId) as { dedupe_key: string | null } | null)?.dedupe_key ?? null;
  }
  listRecentJobs(limit = 25): JobRow[] {
    return this.jobRows("ORDER BY j.id DESC LIMIT ?", [Math.max(1, Math.trunc(limit))]);
  }

  resumeWriters(actions: readonly Resume[], restart?: (job: JobRow) => void) {
    if (!this.db.inTransaction) throw new Error("Expected reservation transaction");
    const ops = new OperationStore(this.db,this.beforeWrite);
    for (const { id, action } of actions) {
      const link = this.getJobExecution(id);
      const current = link && ops.get(link.run_id);
      if (!current || link?.owner_token !== null || current.stage === "settle-add" ||
          current.id !== operationId(current.kind,id,this.jobExecutionGeneration(id)!))
        throw new Error("Missing reservation checkpoint");
      if (action === "retry" && current.status === "failed") this.retryJob(id);
      else if (action === "restart" && current.status === "cancelled" && restart) restart(this.retryJob(id));
      else if (action === "wake" && ["ready","running","waiting"].includes(current.status)) {
        // Joining work must not bypass an indexer cooldown or a retry delay.
        if (current.stage !== "wait-provider" && current.failure === null && !ops.wake(current.id))
          throw new Error("Invalid reservation state");
      } else throw new Error("Reservation writer changed during admission");
    }
  }

  withdrawWork(plan: WithdrawalPlan, service: WithdrawalService) {
    this.beforeWrite();
    return applyWithdrawal(this.db,this,plan,service);
  }

  cancelAcquisition(jobId: number) {
    this.transaction(() => {
      const job = this.getJob(jobId);
      const link = this.getJobExecution(jobId);
      const generation = this.jobExecutionGeneration(jobId);
      if (!job || !isOperationJob(job.type)) throw new Error("Missing acquisition job");
      if (job.status === "succeeded" || job.status === "cancelled") return;
      if (!link || link.owner_token !== null || generation === null) throw new Error("Invalid acquisition job link");
      const ops = new OperationStore(this.db,this.beforeWrite);
      const current = ops.get(link.run_id);
      // The execution reader also resolves archived failures. They have no live writer to redirect.
      if (!current && job.status === "failed") return;
      if (link.run_id !== operationId(job.type,jobId,generation)) throw new Error("Invalid acquisition job link");
      const registration = jobPolicy[job.type].registration;
      if (!current || current.kind !== job.type || !registration) throw new Error("Invalid acquisition operation");
      if (current.stage === "settle-add") return;
      if (pendingRegistration(job.type,current.stage)) {
        ops.redirect(current.id,current.stage,"settle-add",current.state_json === null ? undefined : JSON.parse(current.state_json));
      } else if (job.status !== "failed") this.markJobCancelled(jobId);
    });
  }

  markJobCancelled(jobId: number, reason?: string | null): JobRow {
    return this.transaction(() => {
      const job = this.getJob(jobId);
      if (!job) throw new Error(`Job ${jobId} not found`);
      if (["succeeded", "failed", "cancelled"].includes(job.status)) return job;
      this.lifecycle.control(jobId, "cancel");
      return this.getJob(jobId)!;
    });
  }
  retryJob(jobId: number): JobRow {
    return this.transaction(() => {
      const job = this.getJob(jobId);
      if (!job) throw new Error(`Job ${jobId} not found`);
      if (!["failed", "cancelled"].includes(job.status)) return job;
      if (!isOperationJob(job.type)) throw new Error("Historical job cannot be retried");
      this.lifecycle.control(jobId, "retry");
      if (job.type === bookJobs.acquire || job.type === bookJobs.import)
        retryReservation(this.db,job,this.acquisitionParts,nowIso());
      return this.getJob(jobId)!;
    });
  }

}
