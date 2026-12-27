import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { executionJoin, liveExecution } from "../execution-link";
import { ownsReservation, type Writer } from "@podible/engine/demand";
import { bookScope, bookSelection, cancelSources, outstandingSource, restoreInspection } from "./discovery";
import { AcquisitionParts } from "./parts";
import { AttemptStore, attemptDemand, reservationManifest } from "@podible/lifecycle/store";
import { jobPolicy, type JobName } from "../../job-types";

// A continuation is not a new grant of demand or file ownership. Snapshot
// the exact item overlap and the last event the new job could have seen.
export function installHandoffs(db: Database) {
  db.exec(`CREATE TABLE IF NOT EXISTS lifecycle_job_handoffs(
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    previous_job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    item_id TEXT NOT NULL REFERENCES lifecycle_items(id) ON DELETE CASCADE,
    through_sequence INTEGER NOT NULL CHECK(through_sequence>=0),
    PRIMARY KEY(job_id,item_id), CHECK(previous_job_id<job_id)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_job_successors ON lifecycle_job_handoffs(previous_job_id);`);
}

export { handoff } from "@podible/lifecycle/coordination";

export type WriterEvidence = {
  book_id:number|null; state_json:string|null; publisher:number;
  live: number | null; status: string | null; stage: string | null; kind: JobName;
  effect: number; footprint:string|null; authorized:number;
};

// The outer query names the acquisition "a". An undecided receipt must
// not hide a grant that may have changed the client or library. A matching,
// verified publication is already acknowledged. A withdrawal may discard it
// before activation if the separate staged-write check also clears.
export const pendingWrite = sql`EXISTS(
  SELECT 1 FROM lifecycle_engine_events e WHERE e.acquisition_id=a.id
    AND e.turn=(SELECT max(turn) FROM lifecycle_engine_events WHERE acquisition_id=a.id AND decision IS NOT NULL)
    AND e.decision->>'$.effects[0].action.kind' IN ('add','reconcile','publish','check-publication')
    AND NOT EXISTS(
      SELECT 1 FROM lifecycle_engine_events r WHERE r.acquisition_id=e.acquisition_id AND r.turn=e.turn+1
        AND e.decision->>'$.effects[0].action.kind' IN ('publish','check-publication')
        AND r.event->>'$.kind'='receipt' AND r.event->>'$.receipt.intent'=e.decision->>'$.effects[0].id'
        AND r.event->>'$.receipt.result.kind'='publication' AND r.event->>'$.receipt.result.value.result.kind'='ready'
        AND r.event->>'$.receipt.result.value.version'=e.decision->>'$.effects[0].action.version'
        AND r.event->>'$.receipt.result.value.destination'=e.decision->>'$.effects[0].action.destination'
    ))`;

// Use the same snapshot for demand admission and withdrawal, including
// an add whose reply may have been lost before the transfer was recorded.
export function writerFields(db: Database) {
  return `j.book_id,o.state_json,${liveExecution(db)} AS live, o.status, o.stage, j.type AS kind,
    a.authority!='unknown' AS authorized,
    CASE WHEN a.reservation_manifest IS ${reservationManifest}
      THEN a.reservation_manifest END AS footprint,
    EXISTS(SELECT 1 FROM lifecycle_publication_intents WHERE publisher_id=a.id) AS publisher,
    (EXISTS(SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=a.id)
     OR EXISTS(SELECT 1 FROM lifecycle_versions v JOIN lifecycle_publications p ON p.version_id=v.id
       WHERE v.acquisition_id=a.id AND p.status='staged')) AS effect`;
}

export type Lookup = {
  aliases?:ReadonlyMap<string,number>; kind?:JobName;
  request?:string; unscoped?:boolean; exclude?:number;
  reason?:string; pinned?:number; directed?:boolean;
};
type Binding = WriterEvidence & {
  attempt:string; reason:string; job:number; directed:number; required_request_id:string|null; payload_json:string|null;
};

function binding(db:Database) {
  return `a.id AS attempt,a.reason,a.required_request_id,j.id AS job,j.payload_json,${writerFields(db)},
    EXISTS(SELECT 1 FROM lifecycle_contributions WHERE job_id=j.id AND requested_by IS NOT NULL) AS directed`;
}

function specific(row: Binding) {
  return row.kind === "acquire" ? bookScope(row.payload_json).specific : !!row.directed;
}

// Ownership is read from acquisitions. A timer only establishes liveness.
// When the committing worker disappears, a pending add still fences a retry.
type OwnerRow = {
  id:string; reason:string; authority:string; required_request_id:string|null;
  status:string|null; footprint:string|null; publisher:number; effect:number;
  claims:string; specific:number;
};
export function reservedAcquisitions(db:Database, ids:readonly string[], lookup:Lookup = {}) {
  const {aliases,request,unscoped,exclude,pinned,directed,reason} = lookup;
  if (directed) return [];
  const rows = typedAll(db, sql<OwnerRow>`
    SELECT a.id,a.reason,a.authority,a.required_request_id,o.status,
      CASE WHEN a.reservation_manifest IS ${sql.raw(reservationManifest)} THEN a.reservation_manifest END AS footprint,
      EXISTS(SELECT 1 FROM lifecycle_publication_intents WHERE publisher_id=a.id) AS publisher,
      (EXISTS(SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=a.id)
       OR EXISTS(SELECT 1 FROM lifecycle_versions v JOIN lifecycle_publications p ON p.version_id=v.id
          WHERE v.acquisition_id=a.id AND p.status='staged')
       OR ${pendingWrite}) AS effect,
      a.decision_json->>'$.specific'=1 AS specific,
      (SELECT json_group_array(item_id) FROM (${sql.raw(attemptDemand)}) d
        WHERE d.acquisition_id=a.id AND d.request_id=${request ?? null}) AS claims
    FROM lifecycle_acquisitions a LEFT JOIN operations o ON o.id='acquisition:'||a.id
      AND o.kind='acquisition' AND o.input_json->>'$.acquisitionId'=a.id
    WHERE a.status='open' AND a.id IN (
      SELECT m.acquisition_id FROM lifecycle_acquisition_items m WHERE m.reserved=1 AND m.item_id IN (
        SELECT sibling.item_id FROM lifecycle_acquisition_items wanted
        JOIN lifecycle_acquisitions batch ON batch.id=wanted.acquisition_id AND batch.status='open'
        JOIN lifecycle_acquisition_items sibling ON sibling.acquisition_id=batch.id AND sibling.reserved=1
        WHERE wanted.reserved=1 AND wanted.item_id IN (SELECT value FROM json_each(${JSON.stringify(ids)}))
      )
      UNION SELECT value FROM json_each(${aliases ? JSON.stringify([...aliases.keys()]) : null})
      UNION SELECT id FROM lifecycle_acquisitions WHERE required_request_id=${request ?? null} AND reservation_manifest='[]'
    ) ORDER BY a.created_at,a.rowid`);
  const requested = new Set(ids);
  return rows.flatMap(row => {
    const {id, status} = row;
    const key = aliases?.get(id);
    if (aliases && key===undefined) throw Error("Invalid acquisition target");
    if (!status && !aliases && !id.startsWith("discovery:")) return [];
    if (!status || !row.footprint || row.authority==="unknown")
      throw Error("Incomplete acquisition authorization");
    const writer:Writer<string> = { id, outstanding:!!row.publisher || !!row.effect,
      state:status==="failed" ? "failed" : status==="cancelled" ? "cancelled" :
        status==="done" ? "complete" : "live" };
    const limited = !!row.specific;
    if ((exclude !== undefined && key===exclude) || (reason && reason!==row.reason) ||
        (pinned!==undefined && (pinned ? !limited || String(pinned)!==id : limited))) return [];
    const footprint:string[] = JSON.parse(row.footprint);
    const covered:string[] = request ? JSON.parse(row.claims) : footprint;
    const bound = request && !footprint.length && row.required_request_id===request;
    const items = bound || (unscoped && covered.length) ? [...ids] : covered.filter(item=>requested.has(item));
    return [{owner:key===undefined ? {id} : {id,key},footprint,items,writer,
      occupied:ownsReservation(writer),specific:limited,publishing:!!row.publisher}];
  });
}

// Retry and withdrawal must agree on whether an add may have landed.
export function pendingRegistration(kind: JobName, stage: string | null) {
  return jobPolicy[kind].registration === true && stage === "register";
}

// A failed operation still has a checkpoint. An archived failure does
// not. Treat the latter as history, never as a resumable operation.
export function reservationWriter(db: Database, id: number, attempt: string, row: WriterEvidence): Writer {
  if (row.live === null) throw new Error("Invalid reservation execution link");
  if (row.stage === "settle-add") throw new Error("Settlement cannot own an open acquisition");
  const outstanding = !!row.publisher || !!row.effect || pendingRegistration(row.kind,row.stage) ||
    (row.status==="failed" && row.book_id!==null && outstandingSource(db,id,row.book_id,bookSelection(row.stage,row.state_json)));
  // An existing local import occupies its items without a grant to control a torrent.
  if ((!row.footprint || (!row.authorized && row.kind !== "import")) && (row.live || outstanding))
    throw new Error("Missing acquisition reservation or authorization");
  if (row.status === "failed" && outstanding && new AttemptStore(db).authority(attempt) === "unknown")
    throw new Error("Missing acquisition authorization");
  if (row.status === null && outstanding) throw new Error("Unresolved reservation has no checkpoint");
  return { id, outstanding, state: row.live ? "live" : row.status === "failed" ? "failed"
    : row.status === "done" ? "complete" : row.status === "cancelled" ? "cancelled" : "archived" };
}

// Only the current execution can release or reacquire its coordinator's grant.
// A release import may be a contributor, not the owner of the entire choice.
export function transitionWriter(db:Database,run:string,status:string,at:string,guard:()=>void) {
  const row = typedGet(db, sql<Binding & {
    phase:string; release_id:number|null;
  }>`SELECT ${sql.raw(binding(db))},a.status AS phase,j.release_id
    FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    ${sql.raw(executionJoin)} WHERE e.run_id=${run}`);
  if (!row) return;
  if (row.live===null) throw Error("Invalid reservation execution link");
  const {attempt,job,kind,stage,phase,book_id,release_id,payload_json} = row;
  const store = new AttemptStore(db);
  const settling = stage==="settle-add";
  if (status!=="retry" && status!=="restart") {
    if (phase!=="open" || release_id!==null) return;
    const cancel = status==="cancelled" || settling;
    if (cancel && pendingRegistration(kind,stage)) throw Error("Unsettled "+(book_id ? "book" : "acquisition")+" registration");
    if (status==="failed" && !settling) {
      if (reservationWriter(db,job,attempt,row).outstanding) return;
      // An effect-free pack can be replaced one member at a time.
      if (row.footprint && JSON.parse(row.footprint).length>1) return;
    }
    if (cancel && book_id!==null) cancelSources(db,job,at);
    store.finish(attempt,at,cancel ? "cancelled" : "finished");
    return;
  }
  if (settling) return;
  if (!row.footprint) throw Error("Incomplete acquisition authorization");
  const checkpoint = book_id===null ? row.state_json : bookSelection(stage,row.state_json);
  // A fresh search generation has no checkpoint. Recover the original
  // membership from the ledger, not the worker's encoded media list.
  const reset = status==="restart" && kind==="acquire" && attempt==="discovery:"+job;
  const items:string[] = reset ? typedAll(db, dbSql.selectFrom("lifecycle_acquisition_items").select("item_id").where("acquisition_id", "=", attempt)).map(m=>m.item_id)
    : JSON.parse(row.footprint);
  const request = row.required_request_id ?? undefined;
  const unscoped = !items.length && request;
  if (unscoped) {
    // Suspension prevents a new grant. It does not revoke an open search:
    // its live retry must fence the queued eviction before either can write.
    items.push(...typedAll(db, sql<{item_id:string}>`SELECT item_id FROM lifecycle_demands
      WHERE id=${request} AND withdrawn_at IS NULL AND (${Number(phase==="open")} OR NOT EXISTS (
        SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=lifecycle_demands.item_id))`).map(m=>m.item_id));
    if (!items.length) throw Error("Missing acquisition authorization");
  }
  const others = reservedAcquisitions(db,items,{request});
  for (const other of others) {
    if (other.owner.id===attempt || !other.items.length || !other.occupied) continue;
    // A cancelled contender can queue behind an existing publisher for view
    // reconciliation. It must not reclaim the publisher's reservation.
    if (phase==="cancelled" && other.publishing) return;
    if ((!specific(row) && !other.specific))
      throw Error("Another job already owns this item");
  }
  if (release_id!==null) {
    if (attempt==="book:"+release_id && phase==="finished") store.retrySource(attempt,at);
    return;
  }
  if (reset) store.reserve(attempt,items);
  const grant = store.reservation(attempt);
  if (grant.authority==="unknown" || (phase!=="open" && grant.authority==="request" &&
      !unscoped && (!grant.wanted || grant.uncertain))) throw Error("Missing acquisition authorization");
  if (phase!=="open") store.reopen(attempt,at);
  if (stage==="inspect" && book_id!==null)
    restoreInspection(db,{id:job,type:kind,book_id,release_id,payload_json,status:status==="restart" ? "cancelled" : "failed"},
      new AcquisitionParts(db,guard),checkpoint,at);
}

export { linkJob } from "../job-records";
