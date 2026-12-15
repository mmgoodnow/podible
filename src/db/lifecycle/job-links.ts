import type { Database } from "bun:sqlite";
import type { Writer } from "@podible/engine/demand";
import { AttemptStore } from "@podible/lifecycle/store";
import { jobPolicy, type JobName } from "../../job-types";
import { hasPendingBookAdd } from "../../media/book-search";

import { executionJoin, liveExecution } from "../execution-link";
import { installParts } from "./parts";
import { importDirectedParts, importParts } from "./import-parts";
import { installRecovery } from "./recovery";
import { installBookOutputs } from "./book-outputs";

// A continuation is not a new grant of demand or file ownership. Snapshot
// the exact item overlap and the last event the new job could have seen.
export function installHandoffs(db: Database, upgradeDirected = false) {
  installBookOutputs(db);
  db.exec(`CREATE TABLE IF NOT EXISTS lifecycle_job_handoffs(
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    previous_job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    item_id TEXT NOT NULL REFERENCES lifecycle_items(id) ON DELETE CASCADE,
    through_sequence INTEGER NOT NULL CHECK(through_sequence>=0),
    PRIMARY KEY(job_id,item_id), CHECK(previous_job_id<job_id)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_job_successors ON lifecycle_job_handoffs(previous_job_id);`);
  const installed = () => db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_choices'").get();
  let added: string[] = [];
  if (!installed()) db.transaction(() => {
    if (installed()) return;
    installParts(db);
    importParts(db);
  }).immediate();
  else if (upgradeDirected) added = importDirectedParts(db);
  installRecovery(db, added);
}

export function handoff(db: Database, previous: number, next: number) {
  if (!db.inTransaction) throw new Error("Expected job handoff transaction");
  const result = db.run(`INSERT INTO lifecycle_job_handoffs(job_id,previous_job_id,item_id,through_sequence)
    SELECT child.id,parent.id,c.item_id,COALESCE((SELECT max(sequence) FROM lifecycle_events),0)
    FROM jobs child JOIN jobs parent ON parent.id=?
    JOIN lifecycle_acquisition_items c ON c.acquisition_id=child.acquisition_id AND c.reserved=1
    JOIN lifecycle_acquisition_items p ON p.acquisition_id=parent.acquisition_id AND p.item_id=c.item_id
    WHERE child.id=?`,[previous,next]);
  if (!result.changes) throw new Error("Acquisition handoff has no common items");
}

/** An admission check needs only the requested items, never every job or
 * its payload. The execution determines whether a worker can still run. */
export function reservedJobs(db: Database, itemIds: readonly string[]) {
  if (!itemIds.length) return [];
  const rows = db.query<{ attempt:string; item:string; reason:string; jobId:number; kind:string; live:number|null },[string]>(`
    SELECT a.id AS attempt,m.item_id AS item,a.reason,j.id AS jobId,j.type AS kind,
      ${liveExecution(db)} AS live
    FROM lifecycle_acquisition_items m
    JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND a.status='open'
    JOIN jobs j ON j.acquisition_id=a.id
    ${executionJoin}
    WHERE m.reserved=1 AND m.item_id IN (SELECT value FROM json_each(?)) ORDER BY j.id`).all(JSON.stringify(itemIds));
  if (rows.some(row => row.live === null)) throw new Error("Invalid reservation execution link");
  return rows;
}

// Retry and withdrawal must agree on whether an add may have landed.
export function pendingRegistration(kind: JobName, stage: string | null, decision?: string | null, checkpoint?:string|null) {
  const registration = jobPolicy[kind].registration;
  if (registration === "parts") return hasPendingBookAdd(checkpoint ?? null) ? {add:undefined} : null;
  if (registration === "decision") {
    const add: unknown = decision ? JSON.parse(decision)?.adding : undefined;
    return add === undefined ? null : { add };
  }
  return registration && registration.stage === stage ? { add: undefined } : null;
}

// A failed operation still has a checkpoint. An archived failure does
// not. Treat the latter as history, never as a resumable operation.
export function reservationWriter(db: Database, id: number, attempt: string, evidence: {
  decision?: string | null;
} = {}): Writer {
  const row = db.query<{
    live: number | null; status: string | null; stage: string | null; kind: JobName; effect: number; state_json: string | null;
  }, [number, string]>(`
    SELECT ${liveExecution(db)} AS live, o.status, o.stage, o.state_json, j.type AS kind,
      (EXISTS(SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=a.id)
       OR EXISTS(SELECT 1 FROM lifecycle_publication_intents WHERE publisher_id=a.id)
       OR EXISTS(SELECT 1 FROM lifecycle_versions v JOIN lifecycle_publications p ON p.version_id=v.id
         WHERE v.acquisition_id=a.id AND p.status='staged')) AS effect
    FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id ${executionJoin}
    WHERE j.id=? AND a.id=? AND a.status='open'`).get(id, attempt);
  if (!row || row.live === null) throw new Error("Invalid reservation execution link");
  if (row.stage === "settle-add") throw new Error("Settlement cannot own an open acquisition");
  const outstanding = !!row.effect || !!pendingRegistration(row.kind,row.stage,evidence.decision,row.state_json);
  if (row.status === "failed" && outstanding && new AttemptStore(db).authority(attempt) === "unknown")
    throw new Error("Missing acquisition authorization");
  if (row.status === null && outstanding) throw new Error("Unresolved reservation has no checkpoint");
  return { id, outstanding, state: row.live ? "live" : row.status === "failed" ? "failed"
    : row.status === "done" ? "complete" : row.status === "cancelled" ? "cancelled" : "archived" };
}

/** Several jobs (e.g. download and import) can advance one acquisition.
 * Never parse payloads or idempotency keys to discover ownership. */
export function linkJob(db: Database, jobId: number, acquisitionId: string) {
  if (!db.inTransaction) throw new Error("Job attachment requires a transaction");
  if (!db.run(`UPDATE jobs SET acquisition_id=?1 WHERE id=?2
    AND (acquisition_id IS NULL OR acquisition_id=?1)`,[acquisitionId,jobId]).changes)
    throw new Error("Job is missing or belongs to another acquisition");
}

export function importJobLinks(db: Database) {
  db.exec(`
    ALTER TABLE jobs ADD COLUMN acquisition_id TEXT REFERENCES lifecycle_acquisitions(id) ON DELETE SET NULL;
    CREATE INDEX jobs_by_acquisition ON jobs(acquisition_id,id) WHERE acquisition_id IS NOT NULL;
    UPDATE jobs SET acquisition_id='book:' || release_id WHERE release_id IS NOT NULL;
  `);
  for (const kind of ["movie","tv"]) {
    const table = kind + "_acquisitions";
    if (db.query(`SELECT 1 FROM ${table} a LEFT JOIN jobs j ON j.id=a.job_id
      WHERE a.job_id IS NOT NULL AND (j.id IS NULL OR j.acquisition_id IS NOT NULL) LIMIT 1`).get())
      throw new Error("Ambiguous acquisition job ownership");
    db.exec(`UPDATE jobs SET acquisition_id='${kind}:' || a.id FROM ${table} a WHERE jobs.id=a.job_id`);
  }
}

// Rebuild to drop the inline UNIQUE(job_id). Preserve inbound foreign keys
// and the ID high-water mark even when the newest attempt has been removed.
export function migrateVideoAttemptKeys(db: Database, kind: "movie" | "tv") {
  const table = kind + "_attempt_keys";
  const tv = kind === "tv";
  const columns = tv ? "id,target_id,request_id,decision_json" : "id,target_id,decision_json";
  db.exec(`
    UPDATE original_${kind}_acquisitions AS o SET finished_at=a.finished_at
      FROM lifecycle_acquisitions a WHERE a.id='${kind}:' || o.id AND o.finished_at IS NULL;
    ALTER TABLE ${kind}_acquisitions RENAME TO ${table};
    CREATE TABLE new_${table} (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      target_id INTEGER NOT NULL REFERENCES ${kind}_targets(id),
      decision_json TEXT
      ${tv ? `, request_id INTEGER, UNIQUE(id,target_id),
        FOREIGN KEY(request_id,target_id) REFERENCES tv_request_keys(id,target_id)` : ""}
    );
    INSERT INTO new_${table}(${columns}) SELECT ${columns} FROM ${table};
    UPDATE sqlite_sequence SET seq=(SELECT seq FROM sqlite_sequence WHERE name='${table}')
      WHERE name='new_${table}' AND EXISTS(SELECT 1 FROM sqlite_sequence WHERE name='${table}');
    DROP TABLE ${table};
    ALTER TABLE new_${table} RENAME TO ${table};
    CREATE INDEX ${kind}_acquisitions_target ON ${table}(target_id,id);
    ${tv ? "CREATE INDEX tv_acquisitions_by_request ON tv_attempt_keys(request_id,id DESC);" : ""}
  `);
}
