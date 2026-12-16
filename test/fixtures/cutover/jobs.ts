import type { Database } from "bun:sqlite";

import { AttemptStore } from "@podible/lifecycle/store";
import { linkDiscovery, releaseHandedOff } from "../../../src/db/lifecycle/discovery";
import { hasPendingBookAdd } from "../../../src/media/book-search";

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

export function importDiscovery(db: Database) {
  // The old client could retry a transfer without changing the last failed
  // release phase. Preserve that diagnostic but restore its live ownership.
  db.exec(`UPDATE lifecycle_acquisitions SET status='open',finished_at=NULL
    WHERE status='finished' AND phase='failed' AND id IN (
      SELECT j.acquisition_id FROM jobs j JOIN job_executions e ON e.job_id=j.id
      JOIN operations o ON o.id=e.run_id AND o.status IN ('ready','running','waiting')
      WHERE j.type IN ('download','import') AND j.release_id IS NOT NULL)`);
  const archive = db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'").get();
  const batch = db.query<Parameters<typeof linkDiscovery>[1] & { status:string|null; at:string|null; state_json:string|null },[number]>(`
    SELECT j.id,j.book_id,j.payload_json,j.created_at,o.state_json,
      coalesce(o.status,${archive ? "h.status" : "NULL"}) AS status,
      coalesce(strftime('%Y-%m-%dT%H:%M:%fZ',o.updated_ms/1000.0,'unixepoch'),${archive ? "h.updated_at" : "NULL"}) AS at
    FROM jobs j LEFT JOIN job_executions e ON e.job_id=j.id LEFT JOIN operations o ON o.id=e.run_id
    ${archive ? "LEFT JOIN terminal_history h ON h.job_id=j.id AND h.run_id=e.run_id AND h.generation=j.execution_generation AND h.type=j.type" : ""}
    WHERE j.type='acquire' AND j.book_id IS NOT NULL AND j.release_id IS NULL AND j.acquisition_id IS NULL
      AND j.id>?
    ORDER BY j.id LIMIT 256`);
  const attempts = new AttemptStore(db);
  let cursor = 0;
  for (;;) {
    const rows = batch.all(cursor);
    if (!rows.length) return;
    for (const row of rows) {
      linkDiscovery(db,row);
      if (row.state_json) releaseHandedOff(db,"discovery:" + row.id,row.book_id,row.state_json);
      if (row.status === "succeeded" || row.status === "done" || row.status === "cancelled" ||
          (row.status === "failed" && !hasPendingBookAdd(row.state_json)))
        attempts.finish("discovery:" + row.id,row.at ?? row.created_at,row.status === "cancelled" ? "cancelled" : "finished");
      cursor = row.id;
    }
  }
}
