import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import { dispatch as copyWork } from "@podible/application/reuse-command";
import { reuseFailure } from "@podible/application/reuse-failure";
import { isJobStage, isOperationJob, JOB_TYPES, jobPolicy, metricsKind, retiredComparisons } from "../job-types";
import { terminalHistoryReader } from "./terminal-history";
import { validExecutionLink } from "./execution-link";
import { z } from "zod";
import { live, operationStatuses, type IndependentWork, type Operations } from "@podible/operations/store";
import { metricsId } from "./operations";
import type { Database } from "bun:sqlite";
import type { JobStatus } from "../app-types";
import type { JobReader, JobLifecycle } from "./job-status";
import { bindExecution } from "./job-records";
import { acquisitionWork, reuseWork } from "./lifecycle/acquisition-schedule";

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

export const metricsWork: IndependentWork = {
  kind: metricsKind, leaseMs: 90_000, concurrency: 1,
  accepts: row => row.kind === metricsKind && row.id === metricsId && row.stage === "observe" && row.input_json === '{"v":1}',
};

type JobOperations = Pick<Operations, "get" | "enqueue" | "cancel" | "retryFailed" | "redirect">;

export function operationJobs(db: Database, ops: JobOperations, extra: readonly IndependentWork[] = []) {
  const pending = typedGet(db, dbSql.selectFrom("job_commands").select("id").limit(1));
  const archive = typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'`)
    ? terminalHistoryReader(db) : undefined;
  const foreign = typedGet(db, dbSql.selectFrom("jobs as j")
    .leftJoin("job_executions as e","e.job_id","j.id").leftJoin("operations as o","o.id","e.run_id")
    .select("j.id")
    .where(eb => eb.or([
      // A completed job needs a valid identity, not an executable handler.
      eb.and([eb("o.status","not in",["done","cancelled"]),eb("o.kind","not in",[...JOB_TYPES, ...retiredComparisons])]),
      sql<boolean>`NOT ${sql.raw(validExecutionLink(!!archive))}`,
    ])).limit(1));
  // A format can supply independent work, but never take over a job or reserved lane.
  // An allowlist of job kinds would silently ignore unknown pending work.
  const standalone = typedAll(db, dbSql.selectFrom("operations as o")
    .leftJoin("job_executions as e", "o.id", "e.run_id")
    .select(["o.id", "o.kind", "o.stage", "o.input_json"])
    .where("e.job_id", "is", null)
    .where("o.status", "not in", ["done", "cancelled"]));
  const registry = new Map([metricsWork, copyWork, acquisitionWork, reuseWork].map(work => [work.kind, work]));
  for (const work of extra) {
    if (registry.has(work.kind) || isOperationJob(work.kind) || retiredComparisons.some(kind => kind === work.kind)) throw new Error("Reserved operation kind");
    registry.set(work.kind, work);
  }
  const recognized = standalone.every(row => !row.id.startsWith("job:") && registry.get(row.kind)?.accepts(row));
  // Include failed jobs: retry resumes the stored step, not the first step.
  const stages = typedAll(db, dbSql.selectFrom("operations as o")
    .innerJoin("job_executions as e", "o.id", "e.run_id")
    .select(["o.kind", "o.stage"]).distinct().where("o.status", "not in", ["done", "cancelled"])
    .where("o.kind", "not in", retiredComparisons));
  if (pending || foreign || !recognized || stages.some(row => !isJobStage(row.kind, row.stage)))
    throw new Error("Unconverted jobs or commands prevent SQLite worker startup");

  // Comparisons were read-only. Revoke any remaining leases after validating
  // their original job links. Terminal records stay readable and cannot retry.
  const obsolete = typedAll(db, dbSql.selectFrom("operations as o")
    .innerJoin("job_executions as e", "e.run_id", "o.id")
    .select("o.id").where("o.kind", "in", retiredComparisons).where("o.status", "in", live));
  for (const row of obsolete) ops.cancel(row.id);

  function control(jobId: number, command: "enqueue" | "cancel" | "retry", nextRunAt?: string | null) {
    if (!db.inTransaction) throw new Error("Job control requires a transaction");
    const job = typedGet(db, dbSql.selectFrom("jobs as j").leftJoin("job_executions as e","e.job_id","j.id")
      .select(["j.type","j.execution_generation","e.run_id","e.owner_token"])
      .where("j.id","=",jobId).where(eb => eb.not(eb.exists(
        eb.selectFrom("job_commands").select("id").where("job_id","=",jobId)))));
    if (!job || job.owner_token !== null) throw new Error("Job has another execution owner");
    const kind = job.type;
    if (!isOperationJob(kind)) throw new Error("Unsupported operation job");
    let generation = job.execution_generation;
    let inspection: string | null = null;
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
        const prior = ops.get(id);
        if (prior?.status !== "cancelled") throw new Error("Operation not retryable");
        // Cancellation revokes the lease, not the files already imported.
        if (kind === "acquire" && prior.stage === "inspect") {
          if (!prior.state_json) throw Error("Missing inspection checkpoint");
          inspection = prior.state_json;
        }
      }
      generation++;
    } else if (job.run_id !== null) throw new Error("Job already scheduled");
    const id = operationId(kind, jobId, generation);
    const { stage } = jobPolicy[kind];
    const notBefore = nextRunAt == null ? undefined : Date.parse(nextRunAt);
    if (!ops.enqueue(id, kind, stage, jobOperationInput.parse({ v: 1, jobId, generation }), { notBefore }))
      throw new Error("Job already scheduled");
    bindExecution(db, jobId, job.execution_generation, job.run_id, id);
    if (inspection) ops.redirect(id,stage,"inspect",JSON.parse(inspection));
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
      return typedAll(db, sql<{job_id: number}>`SELECT e.job_id FROM operations o
        JOIN job_executions e ON e.run_id=o.id WHERE o.status IN ('failed','ready','waiting','running')
        ${sql.raw(history)} ORDER BY job_id`).map(row => row.job_id);
    },
    waits(ids) {
      const rows = typedAll(db, sql<{id:string;format:string}>`
        SELECT o.id,i.format FROM json_each(${JSON.stringify(ids)}) ids
        CROSS JOIN operations o ON o.id=ids.value
        JOIN job_executions e ON e.run_id=o.id JOIN jobs j ON j.id=e.job_id
        JOIN lifecycle_acquisition_items m ON m.acquisition_id=j.acquisition_id AND m.reserved=1
        JOIN lifecycle_items i ON i.id=m.item_id
        WHERE o.kind='acquire' AND o.status='waiting' AND o.stage='wait-provider'`);
      return new Map(rows.map(row => [row.id,[{ reason:"provider-search" as const, media:z.enum(["audio","ebook"]).parse(row.format) }]]));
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
