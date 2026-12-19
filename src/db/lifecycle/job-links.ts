import type { Database } from "bun:sqlite";
import { ownsReservation, type Writer } from "@podible/engine/demand";
import { AttemptStore, reservationManifest } from "@podible/lifecycle/store";
import { jobPolicy, type JobName } from "../../job-types";
import { hasPendingBookAdd } from "../../media/book-search";

// A request-backed replacement only takes the failed writer's overlapping
// grants. Other members remain reserved for their original request.
export function relinquishFailed(db:Database, candidates:ReturnType<typeof reservedJobs>, needed:readonly string[]) {
  const attempts = new AttemptStore(db);
  for (const {attempt,footprint,items,writers:[writer]} of candidates) {
    const replaced = items.filter(id => needed.includes(id));
    if (!replaced.length) continue;
    if (writer.outstanding || (writer.state !== "failed" && writer.state !== "archived"))
      throw new Error("Cannot replace unresolved item writer");
    const reservation = attempts.reservation(attempt);
    if (reservation.authority !== "request" || reservation.uncertain) throw new Error("Incomplete acquisition authorization");
    if (replaced.length < footprint.length) attempts.handoff(attempt,replaced);
    else attempts.finish(attempt,new Date().toISOString());
  }
}

import { executionJoin, liveExecution } from "../execution-link";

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
  live: number | null; status: string | null; stage: string | null; kind: JobName;
  effect: number; state_json: string | null; footprint:string|null; authorized:number;
};

// Use the same snapshot for demand admission and withdrawal, including
// an add whose reply may have been lost before the transfer was recorded.
export function writerFields(db: Database, validMembership = "1") {
  return `${liveExecution(db)} AS live, o.status, o.stage, o.state_json, j.type AS kind,
    a.authority!='unknown' AS authorized,
    CASE WHEN ${validMembership} AND a.reservation_manifest IS ${reservationManifest}
      THEN a.reservation_manifest END AS footprint,
    (EXISTS(SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=a.id)
     OR EXISTS(SELECT 1 FROM lifecycle_publication_intents WHERE publisher_id=a.id)
     OR EXISTS(SELECT 1 FROM lifecycle_versions v JOIN lifecycle_publications p ON p.version_id=v.id
       WHERE v.acquisition_id=a.id AND p.status='staged')) AS effect`;
}

type Scope = {
  fields: string; join: string; membership: string; target: number; kind: JobName;
};
type Binding = WriterEvidence & { attempt:string; reason:string; job:number };

// Read once per writer, including competitors on the unrequested part of a
// batch. Target-scoped searches can exist before any item has been selected.
export function reservedJobs<T extends object = {}>(db: Database, scope: readonly string[] | Scope,
  facts?: {fields:string; failed(row:Readonly<Binding & T>):{checkpoint:string|null; attached:boolean}|undefined}) {
  const requested = "target" in scope ? null : new Set(scope);
  const target = "target" in scope ? scope : null;
  const rows = db.query<Binding & T,[string|number]>(`
    SELECT a.id AS attempt,a.reason,j.id AS job,${writerFields(db,target?.membership)}
      ${target?.fields ?? facts?.fields ?? ""} FROM lifecycle_acquisitions a
    ${target?.join ?? ""} ${target ? "LEFT" : ""} JOIN jobs j ON j.acquisition_id=a.id
    ${executionJoin}
    WHERE a.status='open' AND ${target ? "k.target_id=? ORDER BY k.id DESC" : `a.id IN (
      SELECT m.acquisition_id FROM lifecycle_acquisition_items m WHERE m.reserved=1 AND m.item_id IN (
        SELECT sibling.item_id FROM lifecycle_acquisition_items wanted
        JOIN lifecycle_acquisitions batch ON batch.id=wanted.acquisition_id AND batch.status='open'
        JOIN lifecycle_acquisition_items sibling ON sibling.acquisition_id=batch.id AND sibling.reserved=1
        WHERE wanted.reserved=1 AND wanted.item_id IN (SELECT value FROM json_each(?))
      )) ORDER BY j.id`}`).all(target?.target ?? JSON.stringify(scope));
  const seen = new Set<string>();
  return rows.map(row => {
    const {job, attempt, reason, kind} = row;
    if (row.live === null || (target && (kind !== target.kind || seen.has(attempt))))
      throw new Error("Invalid reservation execution link");
    seen.add(attempt);
    const evidence = row.status === "failed" && facts?.failed(row);
    if (evidence) {
      row.state_json = evidence.checkpoint;
      if (evidence.attached) row.effect = 1;
    }
    const writer = reservationWriter(db,job,attempt,row);
    if (!row.footprint) throw Error("Incomplete acquisition authorization");
    const footprint: string[] = JSON.parse(row.footprint);
    const items = footprint.filter(id => requested?.has(id));
    return { job, attempt, reason, kind, footprint, items, writers:[writer] as [Writer], occupied:ownsReservation(writer), row };
  });
}

// Retry and withdrawal must agree on whether an add may have landed.
export function pendingRegistration(kind: JobName, stage: string | null, checkpoint:string|null) {
  const registration = jobPolicy[kind].registration;
  return registration === "parts" ? hasPendingBookAdd(checkpoint) : registration?.stage === stage;
}

// A failed operation still has a checkpoint. An archived failure does
// not. Treat the latter as history, never as a resumable operation.
export function reservationWriter(db: Database, id: number, attempt: string, row: WriterEvidence): Writer {
  if (row.live === null) throw new Error("Invalid reservation execution link");
  if (row.stage === "settle-add") throw new Error("Settlement cannot own an open acquisition");
  const outstanding = !!row.effect || pendingRegistration(row.kind,row.stage,row.state_json);
  // An existing local import occupies its items without a grant to control a torrent.
  if ((!row.footprint || (!row.authorized && row.kind !== "import")) && (row.live || outstanding))
    throw new Error("Missing acquisition reservation or authorization");
  if (row.status === "failed" && outstanding && new AttemptStore(db).authority(attempt) === "unknown")
    throw new Error("Missing acquisition authorization");
  if (row.status === null && outstanding) throw new Error("Unresolved reservation has no checkpoint");
  return { id, outstanding, state: row.live ? "live" : row.status === "failed" ? "failed"
    : row.status === "done" ? "complete" : row.status === "cancelled" ? "cancelled" : "archived" };
}

export { linkJob } from "../job-records";
