import { isJobStage, JOB_TYPES, jobPolicy } from "../job-types";
import { sql } from "kysely";
import { LostLease } from "../runtime/lease";
import { randomUUID } from "node:crypto";
import type { Database } from "bun:sqlite";
import type { Selectable } from "kysely";
import { z } from "zod";
import type { DB } from "./schema";
import { dbSql, typedAll, typedGet, typedRun } from "./typed";
import { immediateTransaction } from "../db-transaction";

type Operation = Selectable<DB["operations"]>;
export type IndependentWork = {
  kind: string;
  concurrency: number;
  leaseMs: number;
  accepts(row: Pick<Operation, "id" | "kind" | "stage" | "input_json">): boolean;
};
export type Claim = Operation & { lease: string };
export type Transition =
  | { to: "done" }
  | { to: "ready"; stage: string; state?: z.infer<ReturnType<typeof z.json>> }
  | { to: "waiting"; stage: string; deadline: number; state?: z.infer<ReturnType<typeof z.json>> }
  | { to: "retry"; reason: string; at: number; limit: number };

export const metricsId = "periodic:transfer-metrics";
const live = ["ready", "waiting", "running"] as const;
const terminal = ["done", "cancelled"] as const;

function checkStage(id: string, kind: string, stage: string) {
  if (id.startsWith("job:") && !isJobStage(kind, stage)) throw new Error("Invalid job stage");
}

/** due_ms is the next runnable time, including the expiry of an in-flight lease. */
export class OperationStore {
  constructor(private db: Database, private guard: () => void, private clock = Date.now) {}

  get(id: string) {
    return typedGet(this.db, dbSql.selectFrom("operations").selectAll().where("id", "=", id));
  }

  enqueue(id: string, kind: string, stage: string, input: unknown,
    { repeatCompleted, notBefore }: { repeatCompleted?: boolean; notBefore?: number } = {}) {
    checkStage(id, kind, stage);
    if (notBefore !== undefined && !Number.isSafeInteger(notBefore)) throw new Error("Invalid operation schedule");
    const input_json = JSON.stringify(input);
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      const prior = this.get(id);
      if (prior) {
        if (prior.kind !== kind || prior.input_json !== input_json) throw new Error("Conflicting operation identity");
        if (!repeatCompleted || prior.status !== "done") return false;
        typedRun(this.db, dbSql.deleteFrom("operations").where("id", "=", id));
      }
      typedRun(this.db, dbSql.insertInto("operations").values({
        // Scheduled starts are not subscriptions. A wake must not bypass the minimum start time.
        id, kind, stage, input_json, status: "ready", due_ms: Math.max(notBefore ?? now, now), updated_ms: now,
      }));
      return true;
    });
  }

  claimIndependent(work: IndependentWork, id?: string) {
    return this.claim(work.kind, { ...work, id });
  }

  claim(kind: string, options: { leaseMs: number; concurrency: number; id?: string; accepts?: IndependentWork["accepts"] }): Claim | null {
    const { id, concurrency, leaseMs } = options;
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1 || !Number.isSafeInteger(concurrency) || concurrency < 1)
      throw new Error("Invalid operation limits");
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      let due = dbSql.selectFrom("operations").selectAll().where("kind", "=", kind)
        .where("status", "in", live).where("due_ms", "<=", now);
      if (id !== undefined) due = due.where("id", "=", id);
      const row = typedGet(this.db, due.orderBy("due_ms").orderBy("id").limit(1));
      if (!row) return null;
      if (options.accepts && (row.id.startsWith("job:") || !options.accepts(row)))
        throw new Error("Invalid independent operation");
      const busy = typedGet(this.db, dbSql.selectFrom("operations").select("id")
        .where("kind", "=", kind).where("status", "=", "running").where("due_ms", ">", now)
        .limit(1).offset(concurrency - 1));
      if (busy) return null;
      const lease = randomUUID();
      const claimed = { ...row, status: "running", lease, updated_ms: now, due_ms: now + leaseMs };
      typedRun(this.db, dbSql.updateTable("operations").set({
        status: claimed.status, lease, updated_ms: now, due_ms: claimed.due_ms,
      }).where("id", "=", row.id));
      return claimed;
    });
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
    admission: (busy: number[]) => (jobId: number) => boolean) {
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      const linked = dbSql.selectFrom("operations as o")
        .innerJoin("job_executions as e", "o.id", "e.run_id")
        .select(["o.id", "e.job_id", "o.kind", "e.owner_token"]);
      const busy = typedAll(this.db, linked.where("o.status", "=", "running").where("o.due_ms", ">", now));
      if (busy.filter(row => row.kind === kind).length >= options.concurrency) return null;
      const canClaim = admission(busy.map(row => row.job_id));
      const due = linked.where("o.kind", "=", kind).where("o.status", "in", live)
        .where("o.due_ms", "<=", now).orderBy("o.due_ms").orderBy("o.id").limit(64);
      for (let offset = 0; ; offset += 64) {
        const batch = typedAll(this.db, due.offset(offset));
        for (const row of batch) {
          if (row.owner_token === null && canClaim(row.job_id))
            return this.claim(kind, { ...options, id: row.id });
        }
        if (batch.length < 64) return null;
      }
    });
  }

  renew(claim: Claim, leaseMs: number) {
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) throw new Error("Invalid lease");
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      return typedRun(this.db, dbSql.updateTable("operations").set({ due_ms: now + leaseMs, updated_ms: now })
        .where("id", "=", claim.id).where("lease", "=", claim.lease).where("due_ms", ">", now)).changes === 1;
    });
  }

  /** Signal by durable operation ID. A wake racing with a running observer prevents it parking. */
  wake(id: string) {
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      return typedRun(this.db, dbSql.updateTable("operations").set(eb => ({
        updated_ms: now, wake_seq: eb("wake_seq", "+", 1),
        due_ms: eb.case().when("status", "=", "waiting").then(now).else(eb.ref("due_ms")).end(),
      })).where("id", "=", id).where("status", "in", live)).changes === 1;
    });
  }

  cancel(id: string) {
    return immediateTransaction(this.db, this.guard, () =>
      typedRun(this.db, dbSql.updateTable("operations").set({
        status: "cancelled", lease: null, updated_ms: this.clock(),
      }).where("id", "=", id).where("status", "in", live)).changes === 1);
  }

  /** Completion is a hint. Running readers keep their lease and observe the
   * changed sequence when they try to park; sleepers become immediately due. */
  signalTransfers(source?: string) {
    const now = this.clock();
    let query = dbSql.updateTable("operations").set(eb => ({
      updated_ms: now, wake_seq: eb("wake_seq", "+", 1),
      due_ms: eb.case().when("status", "=", "waiting").then(now).else(eb.ref("due_ms")).end(),
    })).where("stage", "=", "observe-transfer").where("status", "in", ["waiting", "running"]);
    if (source !== undefined) query = query.where(sql<string>`json_extract(state_json, '$.source')`, "=", source);
    return immediateTransaction(this.db, this.guard, () => typedRun(this.db, query).changes);
  }

  /** External I/O happens outside this call. Only synchronous domain writes may join the commit. */
  advance(claim: Claim, apply: () => Transition) {
    return immediateTransaction(this.db, this.guard, () => {
      const current = this.get(claim.id);
      if (!current || current.lease !== claim.lease || current.due_ms <= this.clock())
        throw new LostLease("Operation lease expired or revoked");
      const step = apply();
      if ("stage" in step) checkStage(current.id, current.kind, step.stage);
      const now = this.clock();
      const failures = step.to === "retry" ? current.failures + 1 : 0;
      let status: string, due = now;
      switch (step.to) {
        case "retry":
          status = failures >= step.limit ? "failed" : "ready";
          due = step.at;
          break;
        case "waiting":
          status = "waiting";
          if (current.wake_seq === claim.wake_seq) due = step.deadline;
          break;
        case "ready": case "done": status = step.to; break;
        default: throw new Error("Invalid operation transition");
      }
      if (!Number.isSafeInteger(due) || (step.to === "retry" && (!Number.isSafeInteger(step.limit) || step.limit < 1)))
        throw new Error("Invalid operation timing or retry limit");
      // Never carry one stage's cursor into a different handler. A retry, in
      // contrast, must resume the exact input and cursor that failed.
      const state_json = step.to === "retry" ? current.state_json :
        step.to === "done" || step.state === undefined ? null : JSON.stringify(z.json().parse(step.state));
      const changed = typedRun(this.db, dbSql.updateTable("operations").set({
        state_json,
        stage: "stage" in step ? step.stage : current.stage, status, failures,
        failure: step.to === "retry" ? step.reason : null, due_ms: due, updated_ms: now, lease: null,
      }).where("id", "=", claim.id).where("lease", "=", claim.lease).where("due_ms", ">", now));
      if (!changed.changes) throw new LostLease("Operation lease lost during commit");
      return status;
    });
  }

  failed(kind: string) {
    return typedAll(this.db, dbSql.selectFrom("operations").select(["id", "input_json", "failure", "failures"])
      .where("kind", "=", kind).where("status", "=", "failed").orderBy("updated_ms", "desc").limit(101));
  }

  /** Save work completed by a parallel child without releasing the parent lease. */
  checkpoint(claim: Claim, state: z.infer<ReturnType<typeof z.json>>, stage = claim.stage) {
    return immediateTransaction(this.db, this.guard, () => {
      checkStage(claim.id, claim.kind, stage);
      const state_json = JSON.stringify(z.json().parse(state));
      const now = this.clock();
      const result = typedRun(this.db, dbSql.updateTable("operations").set({ state_json, stage, updated_ms: now })
        .where("id", "=", claim.id)
        .where("lease", "=", claim.lease).where("due_ms", ">", now));
      if (!result.changes) throw new LostLease("Operation checkpoint lost ownership");
    });
  }

  retryFailed(kind: string, id: string) {
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      return typedRun(this.db, dbSql.updateTable("operations").set({
        status: "ready", due_ms: now, updated_ms: now, failures: 0, failure: null,
      }).where("kind", "=", kind).where("id", "=", id).where("status", "=", "failed")).changes === 1;
    });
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
