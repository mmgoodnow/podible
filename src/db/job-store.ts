import type { Database } from "bun:sqlite";
import { reservationAction, type Resume, type WithdrawalPlan } from "@podible/engine/demand";
import { AttemptStore } from "@podible/lifecycle/store";
import { assertPositiveInt } from "./positive-id";
import { dbSql, typedGet, typedRun } from "./typed";
import { operationId, operationJobs } from "./operation-jobs";
import { z } from "zod";
import { handoff, linkJob, pendingRegistration } from "./lifecycle/job-links";
import { AcquisitionParts } from "./lifecycle/parts";
import { assignDestination, splitDestination } from "./lifecycle/writer-destinations";
import { applyWithdrawal, type WithdrawalService } from "./lifecycle/withdrawal";
import { ChoiceRecovery } from "./lifecycle/recovery";
import { bookReleaseRows, reviewProducer } from "./lifecycle/book-attempts";
import { assertDiscovery, bookChoice, bookWriters, linkDiscovery, retryReservation } from "./lifecycle/discovery";
import { bookJobs, type BookFormat } from "../media/formats";
import { usesLifecycle } from "./lifecycle/installation";
import { candidateHistory } from "./lifecycle/decisions";
import type { RejectionReason } from "@podible/engine/acquisition";
import { OperationStore } from "./operations";
import type { JobWait } from "./job-status";
import { jobPolicy } from "../job-types";
import { finalizeJobJournalMigration, nowIso } from "../db";
import type { JobRow, JobStatus, JobType } from "../app-types";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";

type CreateJobInput = {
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
  authorization?: "independent" | "request";
};

// Never infer that an existing journal is idle. Only initialize an empty
// installation or accept the explicit handoff marker from the offline importer.
export function initializeJobs(db: Database, extra?: Parameters<typeof operationJobs>[2]) {
  const converted = () => db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='operation_cutover'").get();
  if (!converted()) db.transaction(() => {
    if (!converted()) {
      if (db.query("SELECT 1 FROM jobs UNION ALL SELECT 1 FROM job_commands LIMIT 1").get())
        throw new Error("Unconverted jobs: stage the previous release's offline handoff before starting");
      finalizeJobJournalMigration(db);
      db.exec("CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY) STRICT; INSERT INTO operation_cutover VALUES (1)");
    }
  }).immediate();
  const rows = db.query<{version:number}, []>("SELECT version FROM operation_cutover").all();
  if (rows.length !== 1 || rows[0]?.version !== 1) throw new Error("Invalid operation cutover");
  return operationJobs(db, new OperationStore(db, () => {}), extra);
}

export class JobStore {
  get acquisitionParts() {
    return usesLifecycle(this.db) ? new AcquisitionParts(this.db,this.beforeWrite) : null;
  }

  get recoveries() {
    return new ChoiceRecovery(this.db,this.beforeWrite,usesLifecycle(this.db));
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
    if (!usesLifecycle(this.db)) return;
    this.beforeWrite();
    handoff(this.db,previous,next);
  }

  recordTransferRejection(job: JobRow, itemId: string, reason: RejectionReason, action: "next"|"stop") {
    if (!usesLifecycle(this.db)) return;
    if (!this.db.inTransaction || !job.release_id)
      throw new Error("Transfer rejection requires a bound job transaction");
    this.beforeWrite();
    const id = this.boundAcquisition(job);
    const attempts = new AttemptStore(this.db);
    attempts.authority(id);
    attempts.rejectAttached(id,{releaseId:id,jobId:job.id,reason,action},nowIso(),itemId);
  }

  // Deleting a book cascades through releases and execution links, but not
  // operations. Fence the whole set before SQLite removes those links.
  protected retireBookJobs(bookId: number) {
    if (!this.db.inTransaction) throw new Error("Book removal requires a transaction");
    const runs = dbSql.selectFrom("job_executions as e")
      .innerJoin("jobs as j", "j.id", "e.job_id")
      .leftJoin(bookReleaseRows(this.db), "r.id", "j.release_id")
      .select("e.run_id")
      .where(eb => eb.or([eb("j.book_id", "=", bookId), eb("r.book_id", "=", bookId)]));
    if (typedGet(this.db, dbSql.selectFrom("operations").select("id").where("id", "in", runs)
      .where("status", "=", "running").limit(1)))
      throw new Error("A worker is still updating this book. Wait for it to stop before removing the book.");
    typedRun(this.db, dbSql.updateTable("operations").set({ status: "cancelled", updated_ms: Date.now() })
      .where("id", "in", runs).where("status", "in", ["ready", "waiting", "failed"]));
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
    return this.jobRows("ORDER BY j.id").filter((job) => job.status !== "succeeded");
  }
  listActivityJobs(): JobRow[] {
    const reader = this.lifecycle.reader;
    const relevant = (job: JobRow) => job.status !== "succeeded" && job.status !== "cancelled";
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
  createJob(input: CreateJobInput): JobRow {
    return this.transaction(() => {
      const now = nowIso();
      if (input.authorization && (input.type !== "download" || !input.releaseId))
        throw new Error("Download authorization requires a release");
      const destination = input.releaseId && (input.type === bookJobs.download || input.type === bookJobs.import) &&
        usesLifecycle(this.db) ? splitDestination(input.payload) : null;
      const payload = input.authorization === "request" && !usesLifecycle(this.db)
        ? Object.assign({},input.payload,{requiresDemand:true}) : destination?.options ?? input.payload;
      if (input.status && input.status !== "queued")
        throw new Error("New jobs must be enqueued, not assigned an execution status");
      const row = (this.db
            .query(
              `INSERT INTO jobs(type,book_id,release_id,payload_json,max_attempts,created_at,dedupe_key)
            VALUES(?,?,?,?,?,?,?) ON CONFLICT(dedupe_key) DO UPDATE SET dedupe_key=excluded.dedupe_key RETURNING *`
            )
            .get(
              input.type,
              input.bookId ?? null,
              input.releaseId ?? null,
              payload === undefined ? null : JSON.stringify(payload),
              input.maxAttempts ?? jobPolicy[input.type]?.attempts ?? 5,
              now,
              input.idempotencyKey ?? null
            ) as JobRow);
      if (
        row.type !== input.type ||
        row.book_id !== (input.bookId ?? null) ||
        row.release_id !== (input.releaseId ?? null)
      )
        throw new Error("Job identity reused for another operation");
      if (input.releaseId != null && usesLifecycle(this.db)) {
        const id = "book:" + input.releaseId;
        linkJob(this.db,row.id,id);
        if (input.authorization) new AttemptStore(this.db).authorize(id,input.authorization);
      }
      if (!this.getJobExecution(row.id)) {
        if (destination && !assignDestination(this.db,row.id,destination.grant))
          throw new Error("Cannot assign writer destination");
        if (row.type === bookJobs.acquire && row.book_id !== null && row.release_id === null && usesLifecycle(this.db))
          linkDiscovery(this.db,{...row,book_id:row.book_id});
        if (input.previousJobId !== undefined) this.linkContinuation(input.previousJobId,row.id);
        if (input.reviewAssetIds?.length && usesLifecycle(this.db)) {
          const producer = reviewProducer(this.db,row.id,input.reviewAssetIds);
          if (producer) this.linkContinuation(producer,row.id);
        }
        this.lifecycle.control(row.id, "enqueue", input.nextRunAt);
      }
      return this.getJob(row.id)!;
    });
  }

  bookWriters(bookId: number, formats: readonly BookFormat[]) {
    return bookWriters(this.db,bookId,formats)?.map(({writer,...row}) => {
      if (!writer) throw new Error("Download may already exist. Retry job " + row.job + " before searching again.");
      return {...row,writer};
    }) ?? null;
  }

  bookReservations(bookId: number, formats: readonly BookFormat[]) {
    return bookWriters(this.db,bookId,formats)?.map(({job,items,specific}) => ({job,items,specific})) ?? null;
  }

  bookChoice(job:JobRow) {
    return bookChoice(this.db,this.acquisitionParts,job);
  }

  protected hasEditionWork(id:number) {
    if (usesLifecycle(this.db) && this.jobRows(
      "JOIN lifecycle_writer_destinations d ON d.job_id=j.id WHERE d.version_id=?",["book:"+id]
    ).some(job => job.status === "queued" || job.status === "running" || job.status === "failed")) return true;
    const other = usesLifecycle(this.db) ? "j.type NOT IN ('download','import') AND " : "";
    return this.jobRows("WHERE " + other + "json_valid(j.payload_json) AND CAST(json_extract(j.payload_json, '$.manifestationId') AS INTEGER) = ?",[id])
      .some(job => job.status === "queued" || job.status === "running");
  }

  // Query live item membership, never the requester who happened to queue the job.
  reservationWanted(jobId: number, item: string) {
    if (!usesLifecycle(this.db)) return null;
    const attempt = this.db.query<{ id: string }, [number]>(`
      SELECT a.id FROM lifecycle_acquisitions a JOIN jobs j ON j.acquisition_id=a.id
      WHERE j.id=? AND a.status='open'`).get(jobId);
    if (!attempt) throw new Error("Missing open acquisition for job");
    return new AttemptStore(this.db).wanted(attempt.id).includes(item);
  }

  assertBookReservation(job: JobRow) {
    if (job.book_id === null) throw new Error("Missing book search identity");
    assertDiscovery(this.db, { ...job, book_id:job.book_id });
  }

  findQueuedOrRunningJobByAsset(type: JobType, assetId: number): JobRow | null {
    const rows = this.listJobsByType(type).filter((job) => job.status === "queued" || job.status === "running");
    for (const row of rows) {
      try {
        const payload = row.payload_json ? (JSON.parse(row.payload_json) as Record<string, unknown>) : {};
        if (Number(payload.assetId) === assetId) return row;
      } catch {
        // ignore malformed payloads
      }
    }
    return null;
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
  listJobsByType(type: JobType): JobRow[] {
    return this.jobRows("WHERE j.type = ? ORDER BY j.id DESC", [type]);
  }
  readBookActivity(bookId: number): { jobs: JobRow[]; activeAcquisition: boolean } {
    const jobs = this.jobRows("WHERE j.book_id=? AND j.type IN ('acquire','download','import') ORDER BY j.id DESC LIMIT 12", [bookId]);
    const ids = this.db.query<{ id: number }, [number]>("SELECT id FROM jobs WHERE book_id=? AND type='acquire'").all(bookId).map(row => row.id);
    return { jobs, activeAcquisition: [...this.getJobStatuses(ids).values()].some(status => status === "queued" || status === "running") };
  }
  listReleaseDownloadJobs(releaseId: number): JobRow[] {
    return this.jobRows("WHERE j.release_id=? AND j.type='download' ORDER BY j.id DESC", [releaseId]);
  }
  private boundAcquisition(job:JobRow) {
    const row = this.db.query<{id:string},[number,string,number|null,number|null]>(`
      SELECT acquisition_id AS id FROM jobs WHERE id=? AND type=? AND book_id IS ? AND release_id IS ?
        AND acquisition_id IS NOT NULL`).get(job.id,job.type,job.book_id,job.release_id);
    if (!row || (job.release_id !== null && row.id !== "book:"+job.release_id))
      throw new Error("Missing acquisition authorization for job");
    return row.id;
  }
  jobAuthority(job:JobRow) {
    if (!usesLifecycle(this.db)) return null;
    return new AttemptStore(this.db).authority(this.boundAcquisition(job));
  }
  downloadAction(job:JobRow) {
    if (!usesLifecycle(this.db)) return null;
    return reservationAction(new AttemptStore(this.db).reservation(this.boundAcquisition(job)));
  }
  requiresRequest(job:JobRow) {
    const authority = this.jobAuthority(job);
    if (authority !== null) return authority !== "independent" && authority !== "both";
    return JSON.parse(job.payload_json ?? "{}").requiresDemand === true;
  }
  // A direct choice joining a background download grants independent
  // permission to finish. Never revoke it when an automatic search joins.
  authorizeDownload(jobId: number, releaseId: number) {
    this.transaction(() => {
      if (usesLifecycle(this.db)) {
        const job = this.getJob(jobId);
        if (!job || job.type !== "download" || job.release_id !== releaseId || !this.jobAuthority(job))
          throw new Error("Invalid download authorization");
        new AttemptStore(this.db).authorize("book:"+releaseId,"independent");
        return;
      }
      this.db.run(`UPDATE jobs SET payload_json=json_remove(payload_json,'$.requiresDemand')
        WHERE id=? AND release_id=? AND type='download' AND payload_json ->> '$.requiresDemand'=1`,
        [jobId,releaseId]);
    });
  }
  latestJobByType(type: JobType): JobRow | null {
    return this.jobRows("WHERE j.type = ? ORDER BY j.id DESC LIMIT 1", [type])[0] ?? null;
  }
  latestJobByDedupePrefix(type: JobType, prefix: string): JobRow | null {
    return this.jobRows("WHERE j.type = ? AND substr(j.dedupe_key,1,?) = ? AND j.book_id IS NULL AND j.release_id IS NULL AND (j.payload_json IS NULL OR j.payload_json='{}') ORDER BY j.id DESC LIMIT 1",
      [type, prefix.length, prefix])[0] ?? null;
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

  cancelAcquisition(jobId: number, decision?: string | null) {
    this.transaction(() => {
      const job = this.getJob(jobId);
      const link = this.getJobExecution(jobId);
      const generation = this.jobExecutionGeneration(jobId);
      if (!job) throw new Error("Missing acquisition job");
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
      const pending = pendingRegistration(job.type,current.stage,decision,current.state_json);
      if (pending) {
        ops.redirect(current.id,current.stage,"settle-add",pending.add === undefined ? undefined : z.json().parse(pending.add));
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
      this.lifecycle.control(jobId, "retry");
      if (job.type === bookJobs.acquire || job.type === bookJobs.download || job.type === bookJobs.import)
        retryReservation(this.db,job,this.acquisitionParts,nowIso());
      return this.getJob(jobId)!;
    });
  }

}
