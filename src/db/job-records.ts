import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import type { JobType } from "../app-types";
import { JOB_TYPES, jobPolicy } from "../job-types";

export function ensureJob(db: Database, input: {
  type: JobType;
  bookId?: number | null;
  releaseId?: number | null;
  maxAttempts?: number;
  idempotencyKey?: string;
}, payload: unknown, now: string) {
  if (!db.inTransaction) throw new Error("Job creation requires a transaction");
  const book_id = input.bookId ?? null;
  const release_id = input.releaseId ?? null;
  const row = typedGet(db, dbSql.insertInto("jobs").values({
    type: input.type, book_id, release_id, created_at: now,
    payload_json: payload === undefined ? null : JSON.stringify(payload),
    max_attempts: input.maxAttempts ?? jobPolicy[input.type]?.attempts ?? 5,
    dedupe_key: input.idempotencyKey ?? null,
  }).onConflict(oc => oc.column("dedupe_key").doUpdateSet(eb => ({
    dedupe_key: eb.ref("excluded.dedupe_key"),
  }))).returningAll());
  if (!row || row.type !== input.type || row.book_id !== book_id || row.release_id !== release_id)
    throw new Error("Job identity reused for another operation");
  return row;
}

/** Several jobs (e.g. download and import) can advance one acquisition.
 * Never parse payloads or idempotency keys to discover ownership. */
export function linkJob(db: Database, jobId: number, acquisitionId: string) {
  if (!db.inTransaction) throw new Error("Job attachment requires a transaction");
  if (!typedRun(db, dbSql.updateTable("jobs").set({ acquisition_id: acquisitionId })
    .where("id", "=", jobId).where(eb => eb.or([eb("acquisition_id", "is", null), eb("acquisition_id", "=", acquisitionId)]))).changes)
    throw new Error("Job is missing or belongs to another acquisition");
}

// A retry of a cancelled or archived run replaces its link and generation
// together. Failed live runs resume in place and never reach this command.
export function bindExecution(db: Database, jobId: number, generation: number, previous: string | null, run: string) {
  if (!db.inTransaction) throw new Error("Execution binding requires a transaction");
  if (previous === null) {
    const inserted = typedRun(db, dbSql.insertInto("job_executions").columns(["job_id", "run_id"])
      .expression(dbSql.selectFrom("jobs").select(["id", sql<string>`${run}`.as("run_id")])
        .where("id", "=", jobId).where("execution_generation", "=", generation)));
    if (!inserted.changes) throw new Error("Job execution changed");
    return;
  }
  const linked = typedRun(db, dbSql.updateTable("job_executions").set({ run_id: run })
    .where("job_id", "=", jobId).where("run_id", "=", previous).where("owner_token", "is", null));
  if (!linked.changes || !typedRun(db, dbSql.updateTable("jobs").set({ execution_generation: generation + 1 })
    .where("id", "=", jobId).where("execution_generation", "=", generation)).changes)
    throw new Error("Job execution changed");
}

/** Only disposable scheduler ticks. Actual sync results live in domain
 * tables. Never prune an archived generation, an evaluation or user work. */
export function retireSyncJobs(db: Database, before: number) {
  if (!db.inTransaction) throw new Error("Sync cleanup requires a transaction");
  const routine = JOB_TYPES.filter(kind => jobPolicy[kind].expireRoutineSuccess);
  if (!db.query<{ foreign_keys: number }, []>("PRAGMA foreign_keys").get()?.foreign_keys)
    throw new Error("Sync cleanup requires foreign keys");
  const rows = typedAll(db, dbSql.selectFrom("operations as o")
    .innerJoin("job_executions as e", "o.id", "e.run_id")
    .innerJoin("jobs as j", "e.job_id", "j.id")
    .select(["o.id", "e.job_id"])
    .where("o.status", "=", "done").where("o.updated_ms", "<", before)
    .where("o.stage", "=", "sync").where("o.kind", "in", routine)
    .whereRef("o.kind", "=", "j.type").where("e.owner_token", "is", null)
    .where("j.book_id", "is", null).where("j.release_id", "is", null)
    .where("j.payload_json", "is", null).where("j.execution_generation", "=", 0)
    .where(sql<boolean>`o.id = 'job:' || j.type || ':' || j.id || ':0'`)
    .where(eb => eb.not(eb.exists(eb.selectFrom("job_commands").select("id").whereRef("job_id", "=", "j.id"))))
    .where(eb => eb.or(routine.flatMap(kind => (jobPolicy[kind].periodic ?? []).map(prefix =>
      eb.and([eb("j.type", "=", kind), sql<boolean>`substr(j.dedupe_key,1,${prefix.length}) = ${prefix}
        AND substr(j.dedupe_key,-1) GLOB '[0-9]'`])))))
    .orderBy("o.updated_ms").limit(20));
  if (!rows.length) return [];
  const removed = typedRun(db, dbSql.deleteFrom("jobs").where("id", "in", rows.map(row => row.job_id)));
  if (removed.changes !== rows.length) throw new Error("Sync history changed");
  return rows.map(row => row.id);
}
