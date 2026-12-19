import type { Database } from "bun:sqlite";
import type { Writer } from "@podible/engine/demand";
import { AttemptStore, reservationManifest } from "@podible/lifecycle/store";
import { jobPolicy, type JobName } from "../../job-types";
import { hasPendingBookAdd } from "../../media/book-search";

import { executionJoin, liveExecution } from "../execution-link";
import { installRecovery } from "./recovery";
import { installBookOutputs } from "./book-outputs";

// A continuation is not a new grant of demand or file ownership. Snapshot
// the exact item overlap and the last event the new job could have seen.
export function installHandoffs(db: Database) {
  installBookOutputs(db);
  db.exec(`CREATE TABLE IF NOT EXISTS lifecycle_job_handoffs(
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    previous_job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    item_id TEXT NOT NULL REFERENCES lifecycle_items(id) ON DELETE CASCADE,
    through_sequence INTEGER NOT NULL CHECK(through_sequence>=0),
    PRIMARY KEY(job_id,item_id), CHECK(previous_job_id<job_id)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_job_successors ON lifecycle_job_handoffs(previous_job_id);`);
  installRecovery(db);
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

/** An admission check needs only the requested items, never every job or
 * its payload. The execution determines whether a worker can still run. */
export function reservedJobs(db: Database, itemIds: readonly string[]) {
  if (!itemIds.length) return [];
  const rows = db.query<WriterEvidence & { attempt:string; item:string; reason:string; jobId:number },[string]>(`
    SELECT a.id AS attempt,m.item_id AS item,a.reason,j.id AS jobId,${writerFields(db)}
    FROM lifecycle_acquisition_items m
    JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND a.status='open'
    JOIN jobs j ON j.acquisition_id=a.id
    ${executionJoin}
    WHERE m.reserved=1 AND m.item_id IN (SELECT value FROM json_each(?)) ORDER BY j.id`).all(JSON.stringify(itemIds));
  if (rows.some(row => row.live === null)) throw new Error("Invalid reservation execution link");
  return rows;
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
