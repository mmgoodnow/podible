import { dispatch as copyWork } from "../media/reuse-command";
import { reuseFailure } from "../media/reuse-failure";
import { isJobStage, isOperationJob, JOB_TYPES, jobPolicy } from "../job-types";
import { terminalHistoryReader } from "./terminal-history";
import { sql } from "kysely";
import { z } from "zod";
import { operationStatuses, type IndependentWork, type Operations } from "@podible/operations/store";
import { metricsId } from "./operations";
import type { Database } from "bun:sqlite";
import type { JobStatus } from "../app-types";
import type { JobReader, JobLifecycle } from "./job-status";
import { dbSql, typedAll, typedRun, typedGet } from "./typed";

// A linked operation is the job's lifecycle. It is never also an outbox job.
// Waiting is queued with a deadline, not a worker holding a concurrency slot.
const statuses = {
  ready: "queued", waiting: "queued", running: "running", done: "succeeded",
  cancelled: "cancelled", failed: "failed",
} as const satisfies Record<typeof operationStatuses[number], JobStatus>;

const operationStatus = z.enum(operationStatuses);
export const jobOperationInput = z.object({
  v: z.literal(1), jobId: z.number().int().positive(), generation: z.number().int().nonnegative(),
}).strict();

export function operationId(kind: string, jobId: number, generation: number) {
  return `job:${kind}:${jobId}:${generation}`;
}

// Called inside the same application transaction as the request or retry.
// Unsupported job types must fail, not silently fall through to a second scheduler.
export const metricsWork: IndependentWork = {
  kind: "torrent_metrics_collect", leaseMs: 90_000, concurrency: jobPolicy.torrent_metrics_collect.concurrency,
  accepts: row => row.id === metricsId && row.stage === "observe" && row.input_json === '{"v":1}',
};

type JobOperations = Pick<Operations, "get" | "enqueue" | "cancel" | "retryFailed">;

export function operationJobs(db: Database, ops: JobOperations, extra: readonly IndependentWork[] = []) {
  const pending = typedGet(db, dbSql.selectFrom("job_commands").select("id").limit(1));
  const archive = db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'").get()
    ? terminalHistoryReader(db) : undefined;
  const foreign = typedGet(db, dbSql.selectFrom("jobs as j")
    .leftJoin("job_executions as e","e.job_id","j.id").leftJoin("operations as o","o.id","e.run_id")
    .select("j.id")
    .$if(!!archive, q => q.where(sql<boolean>`NOT (o.id IS NULL AND e.owner_token IS NULL AND EXISTS (
      SELECT 1 FROM terminal_history h WHERE h.job_id=j.id AND h.type=j.type AND h.generation=j.execution_generation
        AND h.run_id=e.run_id AND h.status IN ('succeeded','failed','cancelled')))`))
    .where(eb => eb.or([
      eb("o.id", "is", null), eb("e.owner_token", "is not", null),
      eb("o.kind", "not in", JOB_TYPES), eb("o.kind", "!=", eb.ref("j.type")),
      sql<boolean>`o.id IS NOT ('job:' || j.type || ':' || j.id || ':' || j.execution_generation)
        OR json_type(o.input_json, '$.v') IS NOT 'integer'
        OR json_type(o.input_json, '$.jobId') IS NOT 'integer'
        OR json_type(o.input_json, '$.generation') IS NOT 'integer'
        OR (SELECT count(*) FROM json_each(o.input_json)) != 3
        OR json_extract(o.input_json, '$.v') IS NOT 1
        OR json_extract(o.input_json, '$.jobId') IS NOT j.id
        OR json_extract(o.input_json, '$.generation') IS NOT j.execution_generation`,
    ])).limit(1));
  // A format can supply independent work, but never take over a job or reserved lane.
  // An allowlist of job kinds would silently ignore unknown pending work.
  const standalone = typedAll(db, dbSql.selectFrom("operations as o")
    .leftJoin("job_executions as e", "o.id", "e.run_id")
    .select(["o.id", "o.kind", "o.stage", "o.input_json"])
    .where("e.job_id", "is", null)
    .where("o.status", "not in", ["done", "cancelled"]));
  const registry = new Map([metricsWork, copyWork].map(work => [work.kind, work]));
  for (const work of extra) {
    if (registry.has(work.kind) || isOperationJob(work.kind)) throw new Error("Reserved operation kind");
    registry.set(work.kind, work);
  }
  const recognized = standalone.every(row => !row.id.startsWith("job:") && registry.get(row.kind)?.accepts(row));
  // Include failed jobs: retry resumes the stored step, not the first step.
  const stages = typedAll(db, dbSql.selectFrom("operations as o")
    .innerJoin("job_executions as e", "o.id", "e.run_id")
    .select(["o.kind", "o.stage"]).distinct().where("o.status", "not in", ["done", "cancelled"]));
  if (pending || foreign || !recognized || stages.some(row => !isJobStage(row.kind, row.stage)))
    throw new Error("Unconverted jobs or commands prevent SQLite worker startup");

  function control(jobId: number, command: "enqueue" | "cancel" | "retry", nextRunAt?: string | null) {
    const job = typedGet(db, dbSql.selectFrom("jobs as j").leftJoin("job_executions as e","e.job_id","j.id")
      .select(["j.type","j.execution_generation","e.run_id","e.owner_token"])
      .where("j.id","=",jobId).where(eb => eb.not(eb.exists(
        eb.selectFrom("job_commands").select("id").where("job_id","=",jobId)))));
    if (!job || job.owner_token !== null) throw new Error("Job has another execution owner");
    const kind = job.type;
    if (!isOperationJob(kind)) throw new Error("Unsupported operation job");
    let generation = job.execution_generation;
    if (command !== "enqueue") {
      const id = operationId(kind, jobId, generation);
      const historical = job.run_id !== null && archive?.read([job.run_id]).get(job.run_id);
      if (historical) {
        if (command !== "retry" || historical.status === "succeeded") throw new Error("History is immutable");
      } else {
        if (job.run_id !== id || ops.get(id)?.kind !== kind) throw new Error("Invalid job owner");
        if (command === "cancel") {
          if (jobPolicy[kind].mode === "maintenance")
            throw new Error("Maintenance must reconcile its effects before stopping");
          if (!ops.cancel(id)) throw new Error("Operation not cancellable");
          return;
        }
        if (ops.retryFailed(kind, id)) return;
        if (ops.get(id)?.status !== "cancelled") throw new Error("Operation not retryable");
      }
      typedRun(db, dbSql.deleteFrom("job_executions").where("job_id", "=", jobId));
      typedRun(db, dbSql.updateTable("jobs").set({ execution_generation: ++generation }).where("id", "=", jobId));
    } else if (job.run_id !== null) throw new Error("Job already scheduled");
    const id = operationId(kind, jobId, generation);
    const { stage } = jobPolicy[kind];
    const notBefore = nextRunAt == null ? undefined : Date.parse(nextRunAt);
    if (!ops.enqueue(id, kind, stage, jobOperationInput.parse({ v: 1, jobId, generation }), { notBefore }))
      throw new Error("Job already scheduled");
    typedRun(db, dbSql.insertInto("job_executions").values({ job_id: jobId, run_id: id }));
  }
  return { control, reader: operationJobReader(db, archive) };
}

function operationJobReader(db: Database, archive?: JobReader): JobReader {
  return {
    activityReuseFailure(id) {
      const row = typedGet(db, dbSql.selectFrom("operations").select("failure")
        .where("id", "=", id).where("kind", "=", "torrent_reuse").where("status", "=", "failed"));
      return row ? reuseFailure(row.failure) : archive?.activityReuseFailure?.(id) ?? null;
    },
    activityJobIds() {
      // Never hydrate successful jobs or their payloads just to build Activity.
      const history = archive ? `UNION ALL SELECT h.job_id FROM terminal_history h
        JOIN job_executions e ON e.job_id=h.job_id AND e.run_id=h.run_id WHERE h.status='failed'` : "";
      return db.query<{job_id: number}, []>(`SELECT e.job_id FROM operations o
        JOIN job_executions e ON e.run_id=o.id WHERE o.status IN ('failed','ready','waiting','running')
        ${history} ORDER BY job_id`).all().map(row => row.job_id);
    },
    waits(ids) {
      const rows = db.query<{id: string; formats: string}, [string]>(`
        SELECT o.id,json_extract(o.state_json,'$.waiting') formats FROM json_each(?) ids
        CROSS JOIN operations o ON o.id=ids.value
        WHERE o.kind='acquire' AND o.status='waiting' AND o.stage='wait-provider'
          AND json_type(o.state_json,'$.waiting')='array'`).all(JSON.stringify(ids));
      return new Map(rows.map(row => [row.id, z.array(z.enum(["audio","ebook"])).max(2)
        .parse(JSON.parse(row.formats)).map(media => ({ reason: "provider-search" as const, media }))]));
    },
    read(ids) {
      const records = new Map<string, JobLifecycle>();
      for (let offset = 0; offset < ids.length; offset += 500) {
        const rows = typedAll(db, dbSql.selectFrom("operations as o")
          .innerJoin("job_executions as e", "e.run_id", "o.id")
          .innerJoin("jobs as j", "j.id", "e.job_id")
          .select(["o.id","o.kind","o.status","o.failures","o.failure","o.updated_ms","o.due_ms","o.input_json",
            "j.id as job_id","j.execution_generation"])
          .whereRef("j.type", "=", "o.kind").where("o.id","in",ids.slice(offset,offset+500)));
        for (const row of rows) {
          const input = jobOperationInput.parse(JSON.parse(row.input_json));
          if (input.jobId !== row.job_id || input.generation !== row.execution_generation ||
              row.id !== operationId(row.kind, input.jobId, input.generation)) throw new Error("Invalid operation job link");
          const status = statuses[operationStatus.parse(row.status)];
          records.set(row.id, { status, error: row.failure, attempt_count: row.failures + Number(
            row.status === "running" || row.status === "done" || row.status === "waiting"),
            next_run_at: status === "queued" && (row.status === "waiting" || row.due_ms > row.updated_ms) ? new Date(row.due_ms).toISOString() : null,
            updated_at: new Date(row.updated_ms).toISOString() });
        }
      }
      if (archive && records.size < ids.length) {
        const missing = ids.filter(id => !records.has(id));
        for (const [id, result] of archive.read(missing)) records.set(id, result);
      }
      return records;
    },
  };
}
