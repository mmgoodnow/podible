import { live, Operations, type OperationPolicy, type OperationRows } from "@podible/operations/store";
import type { Attempt, Reservation } from "@podible/operations/admission";
import { isJobStage, JOB_TYPES, jobPolicy } from "../job-types";
import { sql } from "kysely";
import { LostLease } from "../runtime/lease";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { dbSql, typedAll, typedGet, typedRun } from "./typed";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { syncDiscovery, withdrawnAtFailure } from "./lifecycle/discovery";
import { verificationStage, publicationCursor } from "../media/publication-cursor";

export type { Claim, IndependentWork, Transition } from "@podible/operations/store";
export const metricsId = "periodic:transfer-metrics";
const terminal = ["done", "cancelled"] as const;

const policy: OperationPolicy = {
  checkStage(id, kind, stage) {
    if (id.startsWith("job:") && !isJobStage(kind, stage)) throw new Error("Invalid job stage");
  },
  isIndependent: row => !row.id.startsWith("job:"),
  encodeState: state => JSON.stringify(z.json().parse(state)),
  manualRetryState(row) {
    // Explicit retry renews the verification budget, not the staged version.
    if (row.stage === verificationStage)
      return { ...publicationCursor.parse(JSON.parse(row.state_json ?? "null")), window:null };
  },
  LostLease,
};

function wakeQuery(now: number) {
  return dbSql.updateTable("operations").set(eb => ({
    updated_ms: now, wake_seq: eb("wake_seq", "+", 1),
    due_ms: eb.case().when("status", "=", "waiting").then(now).else(eb.ref("due_ms")).end(),
  }));
}

function operationRows(db: Database, guard: () => void): OperationRows {
  return {
    write<T>(action: SyncTransactionCallback<T>) {
      return immediateTransaction(db, guard, action);
    },
    get: id => typedGet(db, dbSql.selectFrom("operations").selectAll().where("id", "=", id)),
    remove: id => typedRun(db, dbSql.deleteFrom("operations").where("id", "=", id)),
    insert: row => typedRun(db, dbSql.insertInto("operations").values(row)),
    firstDue(kind, now, id) {
      let due = dbSql.selectFrom("operations").selectAll().where("kind", "=", kind)
        .where("status", "in", live).where("due_ms", "<=", now);
      if (id !== undefined) due = due.where("id", "=", id);
      return typedGet(db, due.orderBy("due_ms").orderBy("id").limit(1));
    },
    runningAtOffset: (kind, now, offset) => !!typedGet(db, dbSql.selectFrom("operations").select("id")
      .where("kind", "=", kind).where("status", "=", "running").where("due_ms", ">", now)
      .limit(1).offset(offset)),
    start: (id, change) => typedRun(db, dbSql.updateTable("operations").set(change).where("id", "=", id)),
    update(where, change) {
      const query = dbSql.updateTable("operations").set(change);
      if ("kind" in where) return typedRun(db, query.where("kind", "=", where.kind)
        .where("id", "=", where.id).where("status", "=", where.status)).changes;
      const row = query.where("id", "=", where.id);
      const fenced = "lease" in where
        ? row.where("lease", "=", where.lease).where("due_ms", ">", where.unexpiredAt)
        : row.where("status", "in", where.statuses);
      if (!change.status && !change.state_json) return typedRun(db,fenced).changes;
      const applied = typedGet(db,fenced.returning("kind"));
      if (!applied) return 0;
      syncDiscovery(db,where.id,applied.kind,change);
      return 1;
    },
    wake: (id, now) => typedRun(db, wakeQuery(now).where("id", "=", id).where("status", "in", live)).changes,
  };
}

export class OperationStore extends Operations {
  constructor(private db: Database, private guard: () => void, clock = Date.now) {
    super(operationRows(db, guard), {...policy,failureHandoff:row => withdrawnAtFailure(db,row)}, clock);
  }

  // Include expired leases and due wakeups, not scheduled starts,
  // sleeping retries or independent observation timers.
  queueAgeSeconds(now = this.clock()) {
    const row = typedGet(this.db, dbSql.selectFrom("operations as o")
      .innerJoin("job_executions as e", "e.run_id", "o.id")
      .select(eb => eb.fn.min("o.due_ms").as("oldest"))
      .where("e.owner_token", "is", null)
      .where("o.status", "in", live)
      .where("o.due_ms", "<=", now));
    return (now - (row?.oldest ?? now)) / 1000;
  }

  // The hint can go stale. Eligibility is checked again under the writer lock.
  dueJobs() {
    return new Set(typedAll(this.db, dbSql.selectFrom("operations").select("kind").distinct()
      .where("status", "in", live).where("due_ms", "<=", this.clock())
      .where("id", "like", "job:%")).map(row => row.kind));
  }

  /** Admission and lease acquisition share the writer transaction. Read only
   * live links, not historical jobs or the external execution journal. */
  claimJob(kind: string, options: { leaseMs: number; concurrency: number },
    admission: (busy: number[]) => ((jobId: number) => Attempt<Reservation>) | null) {
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      const linked = dbSql.selectFrom("operations as o")
        .innerJoin("job_executions as e", "o.id", "e.run_id")
        .select(["o.id", "e.job_id", "o.kind", "e.owner_token"]);
      const busy = typedAll(this.db, linked.where("o.status", "=", "running").where("o.due_ms", ">", now));
      const canClaim = admission(busy.map(row => row.job_id));
      if (!canClaim) return null;
      const due = linked.where("o.kind", "=", kind).where("o.status", "in", live)
        .where("o.due_ms", "<=", now).orderBy("o.due_ms").orderBy("o.id").limit(64);
      for (let offset = 0; ; offset += 64) {
        const batch = typedAll(this.db, due.offset(offset));
        for (const row of batch) {
          if (row.owner_token !== null) continue;
          const reservation = canClaim(row.job_id);
          if (!reservation) continue;
          if (reservation === "drain") return reservation;
          const claim = this.claim(kind, { ...options, id: row.id });
          return claim && { claim, reservation };
        }
        if (batch.length < 64) return null;
      }
    });
  }

  /** Completion is a hint. Running readers keep their lease and observe the
   * changed sequence when they try to park; sleepers become immediately due. */
  signalTransfers(source?: string) {
    return this.signal("observe-transfer", source);
  }

  signalPublications(source: string, prefix = false) {
    return this.signal(verificationStage, source, prefix);
  }

  hasPendingPublications(prefix: string) {
    return !!typedGet(this.db, dbSql.selectFrom("operations").select("id")
      .where("stage", "=", verificationStage).where("status", "in", live)
      .where(sql<string>`substr(json_extract(state_json,'$.source'),1,${prefix.length})`, "=", prefix).limit(1));
  }

  private signal(stage: string, source?: string, prefix = false) {
    const now = this.clock();
    let query = wakeQuery(now).where("stage", "=", stage).where("status", "in", ["waiting", "running"]);
    if (stage === "observe-transfer" && source !== undefined) {
      query = query.where(sql<boolean>`(json_extract(state_json,'$.source')=${source} OR EXISTS (
        SELECT 1 FROM json_each(state_json,'$.members') m WHERE m.value ->> '$.source'=${source}))`);
    } else if (source !== undefined) query = query.where(prefix
      ? sql<string>`substr(json_extract(state_json,'$.source'),1,${source.length})`
      : sql<string>`json_extract(state_json, '$.source')`, "=", source);
    return immediateTransaction(this.db, this.guard, () => typedRun(this.db, query).changes);
  }

  failed(kind: string) {
    return typedAll(this.db, dbSql.selectFrom("operations").select(["id", "input_json", "failure", "failures"])
      .where("kind", "=", kind).where("status", "=", "failed").orderBy("updated_ms", "desc").limit(101));
  }

  /** Only disposable scheduler ticks. Actual sync results live in domain
   * tables. Never prune an archived generation, an evaluation or user work. */
  pruneSyncHistory(before: number) {
    const routine = JOB_TYPES.filter(kind => jobPolicy[kind].expireRoutineSuccess);
    return immediateTransaction(this.db, this.guard, () => {
      if (!this.db.query<{ foreign_keys: number }, []>("PRAGMA foreign_keys").get()?.foreign_keys)
        throw new Error("Sync cleanup requires foreign keys");
      const rows = typedAll(this.db, dbSql.selectFrom("operations as o")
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
      if (!rows.length) return 0;
      // Foreign keys protect domain references and cascade only the execution
      // link. A conflict rolls back the operation deletion as well.
      const removed = typedRun(this.db, dbSql.deleteFrom("operations").where("id", "in", rows.map(row => row.id)));
      const jobs = typedRun(this.db, dbSql.deleteFrom("jobs").where("id", "in", rows.map(row => row.job_id)));
      if (removed.changes !== rows.length || jobs.changes !== rows.length) throw new Error("Sync history changed");
      return jobs.changes;
    });
  }

  prune(before: number) {
    return immediateTransaction(this.db, this.guard, () => typedRun(this.db,
      dbSql.deleteFrom("operations").where("id", "in", dbSql.selectFrom("operations").select("id")
        .where(eb => eb.not(eb.exists(eb.selectFrom("job_executions").select("job_id")
          .whereRef("job_executions.run_id", "=", "operations.id"))))
        .where("status", "in", terminal).where("updated_ms", "<", before).orderBy("updated_ms").limit(100))).changes);
  }
}
