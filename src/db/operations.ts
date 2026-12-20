import { live, Operations, type OperationPolicy, type OperationRows } from "@podible/operations/store";
import type { Attempt, Reservation } from "@podible/operations/admission";
import { isJobStage } from "../job-types";
import { bookReleaseRows } from "./lifecycle/book-attempts";
import { retireSyncJobs } from "./job-records";
import { sql } from "kysely";
import { LostLease } from "../runtime/lease";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { dbSql, typedAll, typedGet, typedRun } from "./typed";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { RankingStore, rankingId } from "@podible/lifecycle/rankings";
import { bookRankings, pinned, selection as bookCheckpoint } from "../media/book-ranking";
import { bookFormats } from "../media/formats";
import { releaseOfferFromResult } from "../media/release-offer";
import { validExecutionLink } from "./execution-link";
import { transitionWriter } from "./lifecycle/job-links";
import { assertDiscovery, reservation } from "./lifecycle/discovery";
import { verificationStage, publicationCursor } from "../media/publication-cursor";
import { AttemptStore } from "@podible/lifecycle/store";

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

// Translate the previous worker's movie checkpoint once, without changing
// its lease, attempts, deadlines or ability to retry a failed operation.
export function migrateMovieCheckpoints(db:Database) {
  if (!db.inTransaction) throw new Error("Movie checkpoint migration requires a transaction");
  const attempts = new AttemptStore(db);
  for (const row of db.query<{id:string;decision_json:string;run:string|null;stage:string;state_json:string|null;job:number},[]>(
    `SELECT a.id,a.decision_json,o.id AS run,o.stage,o.state_json,j.id AS job FROM lifecycle_acquisitions a
      LEFT JOIN jobs j ON j.acquisition_id=a.id AND j.type='movie_acquire'
      LEFT JOIN job_executions e ON e.job_id=j.id
      LEFT JOIN operations o ON o.id=e.run_id AND o.kind=j.type
      WHERE a.id GLOB 'movie:*' AND a.status='open' AND json_valid(a.decision_json)`).all()) {
    const {adding,transfer,...rest} = JSON.parse(row.decision_json);
    const receipt = adding ?? transfer;
    if (!receipt && !(rest.publication && row.stage === "observe-transfer")) continue;
    if (!row.run || (adding && transfer) || (receipt && (receipt.jobId !== row.job || "movie:"+receipt.acquisitionId !== row.id)))
      throw new Error("Finish pending movie registrations with the previous worker before upgrading");
    let stage = adding ? "register" : transfer ? "attached" : "acquire";
    let state = receipt ?? null;
    if (transfer && (row.stage === "inspect" || row.stage === "observe-transfer")) {
      const prior = JSON.parse(row.state_json ?? "null");
      if (row.stage === "inspect" || prior?.v === 2) {
        stage = row.stage;
        state = {...prior,[stage === "inspect" ? "transfer" : "attachment"]:transfer};
      }
    }
    if (transfer) rest.transfer = {downloadId:transfer.downloadId};
    attempts.saveDecision(row.id,JSON.stringify(rest));
    db.run("UPDATE operations SET stage=?,state_json=? WHERE id=?",[stage,JSON.stringify(state),row.run]);
  }
}

const legacyFormat = z.union([z.literal("queued"), pinned.extend({
  approved:pinned.shape.approved.unwrap().extend({remainingChoices:rankingId.optional()}).optional(),
})]).optional();
const legacySearch = bookCheckpoint.omit({selection:true}).extend({
  audio:legacyFormat, ebook:legacyFormat, waiting:z.array(z.enum(bookFormats)).max(2).optional(),
});

export function migrateRegistrationCheckpoints(db:Database) {
  if (!db.inTransaction) throw Error("Registration migration requires a transaction");
  db.exec("UPDATE operations SET stage='register' WHERE stage='adding' AND kind IN ('tv_acquire','movie_acquire')");
  const attempts = new AttemptStore(db), rankings = new RankingStore(db);
  type Search = {id:number; book_id:number; created_at:string; payload_json:string; run:string; stage:string; state_json:string|null; valid:number};
  // Only current executions can resume. Failed searches can have finished acquisitions.
  const jobs = db.query<Search,[]>(`SELECT j.id,j.book_id,j.created_at,j.payload_json,o.id AS run,o.stage,o.state_json,
      ${validExecutionLink(false)} AS valid FROM jobs j JOIN job_executions e ON e.job_id=j.id
      JOIN operations o ON o.id=e.run_id WHERE j.type='acquire' AND o.status IN ('ready','running','waiting','failed')`).all();
  for (const job of jobs) {
    const unsafe = () => Error("Unsafe book checkpoint: " + job.run);
    const {id,itemIds} = reservation(job);
    const observing = job.stage === "observe-transfer";
    const raw = job.state_json === null ? {v:1,book:job.book_id} : JSON.parse(job.state_json);
    const state = legacySearch.safeParse(observing ? raw?.attachment : raw).data;
    if (!job.valid || !state || state.book !== job.book_id || JSON.parse(job.payload_json)?.bookId !== state.book) throw unsafe();
    const item = (media:string) => media + ":" + state.book;
    const queued = bookFormats.filter(m => state[m] === "queued").map(item);
    const remaining = bookFormats.filter(m => itemIds.includes(item(m)) && state[m] !== "queued");
    const [media] = remaining;
    if (remaining.length > 1 || state.waiting?.some(m => m !== media) ||
        bookFormats.some(m => state[m] && !itemIds.includes(item(m)))) throw unsafe();
    // Never reacquire a missing sibling. Check the sealed manifest even on a closed attempt.
    attempts.handoff(id,queued);
    if (assertDiscovery(db,job,true) !== media) throw unsafe();
    const selection = media && state[media];
    const completed = state.completed || !media;
    if (selection === "queued" || (completed && (selection || state.attached)) ||
        ((observing || job.stage === "inspect" || job.stage === "attached") && !state.attached) ||
        (job.stage === "settle-add" && !selection?.adding)) throw unsafe();
    let stage = job.stage;
    if (selection) {
      const {approved,adding,rankingId} = selection;
      if (approved?.remainingChoices !== undefined) {
        if (approved.remainingChoices !== rankingId) throw unsafe();
        delete approved.remainingChoices;
      }
      const plan = bookRankings.read(rankings,rankingId,id,{offset:approved?.position ?? 0});
      if (plan.attempts.some(a => a.selection.parts.some(p => p.mediaType !== media))) throw unsafe();
      if (adding) {
        const source = plan.current.selection.parts[adding.part];
        if (!approved || state.attached || !source || (adding.admissionFormat && adding.admissionFormat !== media) ||
            releaseOfferFromResult(source).key !== adding.key ||
            (source.infoHash && source.infoHash.toLowerCase() !== adding.cache.infoHash)) throw unsafe();
        if (stage !== "settle-add") stage = "register";
      }
    }
    const next = {v:1,book:state.book,selection,attached:state.attached,completed:completed || undefined};
    db.run("UPDATE operations SET stage=?,state_json=? WHERE id=?",
      [stage,JSON.stringify(observing ? {...raw,attachment:next} : next),job.run]);
  }
}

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
      const row = query.where("id", "=", where.id);
      const fenced = "kind" in where ? row.where("kind","=",where.kind).where("status","=",where.status)
        : "lease" in where ? row.where("lease", "=", where.lease).where("due_ms", ">", where.unexpiredAt)
        : row.where("status", "in", where.statuses);
      if (!typedRun(db,fenced).changes) return 0;
      const status = "kind" in where ? "retry" : change.status;
      if (status && (status==="retry" || status==="failed" || status==="cancelled" || status==="done" ||
          (status==="ready" && change.stage==="settle-add")))
        transitionWriter(db,where.id,status,new Date(change.updated_ms).toISOString(),guard);
      return 1;
    },
    wake: (id, now) => typedRun(db, wakeQuery(now).where("id", "=", id).where("status", "in", live)).changes,
  };
}

export class OperationStore extends Operations {
  constructor(private db: Database, private guard: () => void, clock = Date.now) {
    super(operationRows(db, guard), policy, clock);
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
      query = query.where(sql<boolean>`EXISTS (
        SELECT 1 FROM json_each(state_json,'$.members') m WHERE m.value ->> '$.source'=${source})`);
    } else if (source !== undefined) query = query.where(prefix
      ? sql<string>`substr(json_extract(state_json,'$.source'),1,${source.length})`
      : sql<string>`json_extract(state_json, '$.source')`, "=", source);
    return immediateTransaction(this.db, this.guard, () => typedRun(this.db, query).changes);
  }

  failed(kind: string) {
    return typedAll(this.db, dbSql.selectFrom("operations").select(["id", "input_json", "failure", "failures"])
      .where("kind", "=", kind).where("status", "=", "failed").orderBy("updated_ms", "desc").limit(101));
  }

  // Deleting a book cascades through releases and execution links, but not
  // operations. Fence the whole set before SQLite removes those links.
  retireBookJobs(bookId: number) {
    if (!this.db.inTransaction) throw new Error("Book removal requires a transaction");
    this.guard();
    const runs = dbSql.selectFrom("job_executions as e")
      .innerJoin("jobs as j", "j.id", "e.job_id")
      .leftJoin(bookReleaseRows(this.db), "r.id", "j.release_id")
      .select("e.run_id")
      .where(eb => eb.or([eb("j.book_id", "=", bookId), eb("r.book_id", "=", bookId)]));
    if (typedGet(this.db, dbSql.selectFrom("operations").select("id").where("id", "in", runs)
      .where("status", "=", "running").limit(1)))
      throw new Error("A worker is still updating this book. Wait for it to stop before removing the book.");
    typedRun(this.db, dbSql.updateTable("operations").set({ status: "cancelled", updated_ms: this.clock() })
      .where("id", "in", runs).where("status", "in", ["ready", "waiting", "failed"]));
  }

  pruneSyncHistory(before: number) {
    return immediateTransaction(this.db, this.guard, () => {
      const runs = retireSyncJobs(this.db, before);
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
        .where(eb => eb.not(eb.exists(eb.selectFrom("job_executions").select("job_id")
          .whereRef("job_executions.run_id", "=", "operations.id"))))
        .where("status", "in", terminal).where("updated_ms", "<", before).orderBy("updated_ms").limit(100))).changes);
  }
}
