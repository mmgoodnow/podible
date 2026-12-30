import { live, Operations, type OperationPolicy, type OperationRows } from "@podible/operations/store";
import { transferSubscribers, waitingForRelease } from "./lifecycle/transfer-signals";
import { operationSnapshot } from "./operation-schedule";
import { isServiceStage, isServiceKind, serviceKinds, servicePolicy, type ServiceKind } from "../service-operations";
import { bookReleaseRows } from "./lifecycle/book-attempts";
import { bookAcquisitions } from "./lifecycle/demand";
import { LostLease } from "../runtime/lease";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { verificationStage, publicationCursor } from "@podible/application/publication-cursor";

export type { Claim, IndependentWork, Transition } from "@podible/operations/store";
export const metricsId = "periodic:transfer-metrics";
export type ScheduleInput = {
  type: ServiceKind;
  bookId?: number | null;
  releaseId?: number | null;
  payload?: unknown;
  maxAttempts?: number;
  idempotencyKey?: string;
  nextRunAt?: string | null;
};
const terminal = ["done", "cancelled"] as const;

const policy: OperationPolicy = {
  checkStage(_id, kind, stage) {
    if (isServiceKind(kind) && !isServiceStage(kind, stage)) throw new Error("Invalid service stage");
  },
  isIndependent: row => !isServiceKind(row.kind),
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
  function currentOperation(id: string) {
    return dbSql.updateTable("operations").where("id", "=", id);
  }

  return {
    write<T>(action: SyncTransactionCallback<T>) {
      return immediateTransaction(db, guard, action);
    },
    get: id => typedGet(db, dbSql.selectFrom("operations").selectAll().where("id", "=", id)),
    remove: id => typedRun(db, dbSql.deleteFrom("operations").where("id", "=", id)),
    insert: row => typedRun(db, dbSql.insertInto("operations").values(row)),
    snapshot: now => operationSnapshot(db, now),
    start(id, change) {
      if (!typedRun(db, currentOperation(id).set(change)).changes)
        throw new LostLease("Operation no longer exists");
    },
    update(where, change) {
      const row = currentOperation(where.id).set(change);
      const fenced = "kind" in where ? row.where("kind","=",where.kind).where("status","=",where.status)
        : "lease" in where ? row.where("status", "=", "running").where("lease", "=", where.lease).where("due_ms", ">", where.unexpiredAt)
        : row.where("status", "in", where.statuses);
      return typedRun(db, fenced).changes;
    },
    wake: (id, now) => typedRun(db, wakeQuery(now).where("id", "=", id).where("status", "in", live)).changes,
  };
}

export class OperationStore extends Operations {
  constructor(private db: Database, private guard: () => void, clock = Date.now) {
    super(operationRows(db, guard), policy, clock);
  }

  schedule(input: ScheduleInput) {
    if (!isServiceKind(input.type)) throw Error("Unknown service operation");
    const config = servicePolicy[input.type];
    const book_id = input.bookId ?? null, release_id = input.releaseId ?? null;
    const max_attempts = input.maxAttempts ?? config.attempts;
    if (!Number.isSafeInteger(max_attempts) || max_attempts < 1) throw Error("Invalid retry limit");
    const input_json = JSON.stringify(input.payload ?? null);
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      const due = input.nextRunAt == null ? now : Date.parse(input.nextRunAt);
      if (!Number.isSafeInteger(due)) throw Error("Invalid operation schedule");
      const row = typedGet(this.db, dbSql.insertInto("operations").values({
        id: "service:" + crypto.randomUUID(), kind: input.type, stage: config.stage, status:"ready",
        created_at: new Date(now).toISOString(), due_ms: Math.max(now, due), updated_ms: now,
        book_id, release_id, input_json, max_attempts, dedupe_key: input.idempotencyKey ?? null,
      }).onConflict(oc => oc.column("dedupe_key").doUpdateSet(eb => ({
        dedupe_key: eb.ref("excluded.dedupe_key"),
      }))).returning(["receipt","kind","book_id","release_id"]));
      if (!row || row.kind !== input.type || row.book_id !== book_id || row.release_id !== release_id)
        throw Error("Receipt identity reused for another operation");
      return row.receipt;
    });
  }

  control(receipt: number, action: "cancel" | "retry") {
    return immediateTransaction(this.db, this.guard, () => {
      const op = typedGet(this.db, dbSql.selectFrom("operations")
        .select(["kind","id","status","stage"]).where("receipt","=",receipt).where("created_at","is not",null));
      if (!op) throw Error("Missing service operation");
      if (!isServiceKind(op.kind)) throw Error("Historical job cannot be retried");
      const config = servicePolicy[op.kind];
      if (action === "cancel") {
        if (["done","failed","cancelled"].includes(op.status)) return;
        if (config.mode === "maintenance") throw Error("Maintenance must reconcile its effects before stopping");
        if (!this.cancel(op.id)) throw Error("Operation not cancellable");
        return;
      }
      if (op.status === "failed" && op.stage !== "archived") {
        if (!isServiceStage(op.kind,op.stage) || !this.retryFailed(op.kind,op.id))
          throw Error("Invalid operation checkpoint");
      } else if (op.status === "cancelled" || (op.status === "failed" && op.stage === "archived")) {
        // Revocation discarded the checkpoint. Keep the same receipt and
        // opaque operation id. An old lease can never finish the new run.
        const now = this.clock();
        const restarted = typedRun(this.db, dbSql.updateTable("operations").set(eb => ({
          generation: eb("generation","+",1), status:"ready", stage:config.stage, state_json:null,
          due_ms:now, updated_ms:now, failures:0, failure:null, wake_seq:0,
        })).where("receipt","=",receipt).where("status","=",op.status));
        if (!restarted.changes) throw Error("Operation restart rejected");
      }
    });
  }

  // Include expired leases and due wakeups, not scheduled starts,
  // sleeping retries or independent observation timers.
  queueAgeSeconds(now = this.clock()) {
    const row = typedGet(this.db, dbSql.selectFrom("operations as o")
      .select(eb => eb.fn.min("o.due_ms").as("oldest"))
      .where("o.created_at", "is not", null)
      .where("o.status", "in", live)
      .where("o.due_ms", "<=", now));
    return (now - (row?.oldest ?? now)) / 1000;
  }

  /** Completion is a hint. Running readers keep their lease and observe the
   * changed sequence when they try to park; sleepers become immediately due. */
  signalTransfers(source?: string) {
    return immediateTransaction(this.db, this.guard, () => {
      const now = this.clock();
      let count = 0;
      for (const [id,state] of transferSubscribers(this.db, source))
        count += typedRun(this.db, wakeQuery(now).set({state_json: JSON.stringify(state)}).where("id","=",id)).changes;
      return count;
    });
  }

  // A viewer retry can advance the current empty-result wait once.
  // It cannot move a provider cooldown, an in-flight read or a client poll.
  signalSearch(id: string) {
    const query = wakeQuery(this.clock()).where("id","=",id).where("kind","=","acquisition")
      .where("stage","=","run").where(waitingForRelease("operations"),"=",1)
      .set({status:"ready",state_json:sql<string>`json_set(state_json,'$.searchSignal',state_json->>'$.turn')`});
    return immediateTransaction(this.db, this.guard, () => typedRun(this.db, query).changes);
  }

  signalPublications(source: string, prefix = false) {
    const query = wakeQuery(this.clock()).where("kind","=","acquisition").where("stage", "=", "run")
      .set({state_json:sql<string>`json_set(state_json,'$.publicationSignal',wake_seq+1)`})
      .where("status", "in", ["waiting", "running"]).where(prefix
        ? sql<string>`substr(json_extract(state_json,'$.source'),1,${source.length})`
        : sql<string>`json_extract(state_json, '$.source')`, "=", source);
    return immediateTransaction(this.db, this.guard, () => typedRun(this.db, query).changes);
  }

  hasPendingPublications(prefix: string) {
    return !!typedGet(this.db, dbSql.selectFrom("operations").select("id")
      .where("kind","=","acquisition").where("stage", "=", "run").where("status", "in", live)
      .where(sql<string>`substr(json_extract(state_json,'$.source'),1,${prefix.length})`, "=", prefix).limit(1));
  }

  failed(kind: string) {
    return typedAll(this.db, dbSql.selectFrom("operations").select(["id", "input_json", "failure", "failures"])
      .where("kind", "=", kind).where("status", "=", "failed").orderBy("updated_ms", "desc").limit(101));
  }

  // Fence both direct acquisitions and service work before deleting a book.
  retireBookJobs(bookId: number) {
    if (!this.db.inTransaction) throw new Error("Book removal requires a transaction");
    this.guard();
    const runs = dbSql.selectFrom("operations as j")
      .leftJoin(bookReleaseRows(this.db), "r.id", "j.release_id")
      .select("j.id as run_id")
      .where(eb => eb.or([eb("j.book_id", "=", bookId), eb("r.book_id", "=", bookId)]))
      .unionAll(dbSql.selectFrom(bookAcquisitions(bookId).as("grant"))
        .select(sql<string>`'acquisition:'||acquisition_id`.as("run_id")));
    if (typedGet(this.db, dbSql.selectFrom("operations").select("id").where("id", "in", runs)
      .where("status", "=", "running").limit(1)))
      throw new Error("A worker is still updating this book. Wait for it to stop before removing the book.");
    typedRun(this.db, dbSql.updateTable("operations").set({ status: "cancelled", updated_ms: this.clock() })
      .where("id", "in", runs).where("status", "in", ["ready", "waiting", "failed"]));
  }

  pruneSyncHistory(before: number) {
    return immediateTransaction(this.db, this.guard, () => {
      const routine = serviceKinds.filter(kind => servicePolicy[kind].expireRoutineSuccess);
      if (!this.db.query<{foreign_keys:number}, []>("PRAGMA foreign_keys").get()?.foreign_keys)
        throw new Error("Sync cleanup requires foreign keys");
      const runs = typedAll(this.db,dbSql.selectFrom("operations").select("id")
        .where("status","=","done").where("updated_ms","<",before).where("stage","=","sync")
        .where("created_at","is not",null).where("book_id","is",null).where("release_id","is",null)
        .where("input_json","=","null").where("generation","=",0)
        .where(eb => eb.or(routine.flatMap(kind => (servicePolicy[kind].periodic ?? []).map(prefix =>
          eb.and([eb("kind","=",kind),sql<boolean>`substr(dedupe_key,1,${prefix.length})=${prefix}
            AND substr(dedupe_key,-1) GLOB '[0-9]'`])))))
        .orderBy("updated_ms").limit(20)).map(row=>row.id);
      if (!runs.length) return 0;
      const removed = typedRun(this.db, dbSql.deleteFrom("operations")
        .where("id", "in", runs).where("status", "=", "done").where("updated_ms", "<", before));
      if (removed.changes !== runs.length) throw new Error("Sync history changed");
      return removed.changes;
    });
  }

  prune(before: number) {
    return immediateTransaction(this.db, this.guard, () => typedRun(this.db,
      dbSql.deleteFrom("operations").where("id", "in", dbSql.selectFrom("operations").select("id")
        .where("created_at", "is", null)
        .where("status", "in", terminal).where("updated_ms", "<", before).orderBy("updated_ms").limit(100))).changes);
  }
}
