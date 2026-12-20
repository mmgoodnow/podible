import type { Database } from "bun:sqlite";
import { executionJoin, liveExecution } from "../execution-link";
import { ownsReservation, type Writer } from "@podible/engine/demand";
import { bookSelection, cancelSources, outstandingSource, restoreInspection } from "./discovery";
import { AcquisitionParts } from "./parts";
import { AttemptStore, attemptDemand, reservationManifest } from "@podible/lifecycle/store";
import { jobPolicy, type JobName } from "../../job-types";

// A request-backed replacement only takes the failed writer's overlapping
// grants. Other members remain reserved for their original request.
export function relinquishFailed(db:Database, candidates:ReturnType<typeof reservedJobs>, needed:readonly string[]) {
  const attempts = new AttemptStore(db);
  for (const {job:{id:attempt},footprint,items,writers:[writer],occupied} of candidates) {
    const replaced = items.filter(id => needed.includes(id));
    if (!replaced.length || occupied || writer.state==="complete" || writer.state==="cancelled") continue;
    if (writer.outstanding || (writer.state !== "failed" && writer.state !== "archived"))
      throw new Error("Cannot replace unresolved item writer");
    const reservation = attempts.reservation(attempt);
    if (reservation.authority !== "request" || reservation.uncertain) throw new Error("Incomplete acquisition authorization");
    if (replaced.length < footprint.length) attempts.handoff(attempt,replaced);
    else attempts.finish(attempt,new Date().toISOString());
  }
}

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
  reuse?:boolean; reason?:string; pinned?:number; directed?:boolean;
};
const specific = `CASE WHEN a.reason IN ('discovery','specific-discovery') THEN a.reason='specific-discovery' ELSE
  EXISTS(SELECT 1 FROM lifecycle_contributions WHERE job_id=j.id AND requested_by IS NOT NULL) END`;
type Binding = WriterEvidence & {
  attempt:string; reason:string; job:number; specific:number; required_request_id:string|null;
};

function binding(db:Database) {
  return `a.id AS attempt,a.reason,a.required_request_id,j.id AS job,${specific} AS specific,${writerFields(db)}`;
}

// Read once per writer, including competitors on the unrequested part of a
// batch. Target-scoped searches can exist before any item has been selected.
export function reservedJobs(db:Database, ids:readonly string[], lookup:Lookup = {}) {
  const {aliases,request,unscoped,exclude,pinned,directed,reason,reuse} = lookup;
  if (directed) return [];
  const rows = db.query<Binding & {claims:string},[string|null,string,string|null]>(`
    SELECT ${binding(db)},
      (SELECT json_group_array(item_id) FROM (${attemptDemand}) d
        WHERE d.acquisition_id=a.id AND d.request_id=?) AS claims
    FROM lifecycle_acquisitions a LEFT JOIN jobs j ON j.acquisition_id=a.id
    ${executionJoin}
    WHERE a.status='open' AND a.id IN (
      SELECT m.acquisition_id FROM lifecycle_acquisition_items m WHERE m.reserved=1 AND m.item_id IN (
        SELECT sibling.item_id FROM lifecycle_acquisition_items wanted
        JOIN lifecycle_acquisitions batch ON batch.id=wanted.acquisition_id AND batch.status='open'
        JOIN lifecycle_acquisition_items sibling ON sibling.acquisition_id=batch.id AND sibling.reserved=1
        WHERE wanted.reserved=1 AND wanted.item_id IN (SELECT value FROM json_each(?))
      )
      UNION SELECT value FROM json_each(?)
      UNION SELECT id FROM lifecycle_acquisitions WHERE required_request_id=?1 AND reservation_manifest='[]'
    ) ORDER BY j.id ${aliases ? "DESC" : "ASC"}`).all(request ?? null,JSON.stringify(ids),
      aliases ? JSON.stringify([...aliases.keys()]) : null);
  const seen = new Set<string>();
  const requested = new Set(ids);
  return rows.flatMap(row => {
    const {job,attempt,kind} = row;
    const key = aliases?.get(attempt);
    if (job===null && !aliases) return [];
    if (aliases && (key===undefined || kind !== lookup.kind || seen.has(attempt)))
      throw new Error("Invalid reservation execution link");
    seen.add(attempt);
    const writer = reservationWriter(db,job,attempt,row);
    if (!row.footprint) throw Error("Incomplete acquisition authorization");
    if ((exclude !== undefined && key===exclude) || (reason && reason!==row.reason) ||
        (reuse!==undefined && reuse!==(row.reason==="reuse")) ||
        (pinned!==undefined && (pinned ? !row.specific || pinned!==job : !!row.specific))) return [];
    const footprint:string[] = JSON.parse(row.footprint);
    const covered:string[] = request ? JSON.parse(row.claims) : footprint;
    const bound = request && !footprint.length && row.required_request_id===request;
    const items = bound || (unscoped && covered.length) ? [...ids] : covered.filter(id=>requested.has(id));
    return [{job:{id:attempt,jobId:job,key},footprint,items,writers:[writer] as [Writer],
      occupied:ownsReservation(writer),specific:!!row.specific,publishing:!!row.publisher}];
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
  const row = db.query<Binding & {
    phase:string; release_id:number|null; payload_json:string|null;
  },[string]>(`SELECT ${binding(db)},a.status AS phase,j.release_id,j.payload_json
    FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    ${executionJoin} WHERE e.run_id=?`).get(run);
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
  const reset = status==="restart" && (row.reason==="discovery" || row.reason==="specific-discovery");
  const items:string[] = reset ? db.query<{item_id:string},[string]>(
    "SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=?").all(attempt).map(m=>m.item_id)
    : JSON.parse(row.footprint);
  const request = row.required_request_id ?? undefined;
  const unscoped = !items.length && request;
  if (unscoped) {
    // Suspension prevents a new grant. It does not revoke an open search:
    // its live retry must fence the queued eviction before either can write.
    items.push(...db.query<{item_id:string},[string,number]>(`SELECT item_id FROM lifecycle_demands
      WHERE id=? AND withdrawn_at IS NULL AND (? OR NOT EXISTS (
        SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=lifecycle_demands.item_id))`)
      .all(request,Number(phase==="open")).map(m=>m.item_id));
    if (!items.length) throw Error("Missing acquisition authorization");
  }
  const others = reservedJobs(db,items,{request,reuse:row.reason==="reuse"});
  for (const other of others) {
    if (other.job.jobId===job || !other.items.length || !other.occupied) continue;
    // A cancelled contender can queue behind an existing publisher for view
    // reconciliation. It must not reclaim the publisher's reservation.
    if (phase==="cancelled" && other.publishing) return;
    if (other.job.id===attempt || (!row.specific && !other.specific))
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
