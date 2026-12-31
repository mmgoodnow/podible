import { Database } from "bun:sqlite";
import { openDatabase } from "../../src/db";

// Mirror revision 61's executable schema. Other tables are installed from
// the application's current DDL, retaining their old job foreign keys.
export function previous() {
  using source = openDatabase(":memory:");
  const db = new Database(":memory:");
  const ddl = source.query<{sql:string},[]>(`SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL
    AND tbl_name NOT IN ('operations','operation_receipts','sqlite_sequence',
      'lifecycle_playback_records','lifecycle_publish_grants','lifecycle_source_observations','video_playback_links',
      'lifecycle_reported_defects','lifecycle_shared_publications','lifecycle_engine_work','lifecycle_engine_wakes',
      'lifecycle_engine_checkpoints','lifecycle_engine_facts','lifecycle_engine_descriptors','lifecycle_engine_seen')
    AND name <> 'eviction_bindings' ORDER BY rowid`).all();
  for (const {sql} of ddl) db.exec(sql.replaceAll("REFERENCES operations(receipt)", "REFERENCES jobs(id)"));
  db.exec(`CREATE TABLE jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, type TEXT NOT NULL,
      book_id INTEGER REFERENCES books(id) ON DELETE CASCADE, release_id INTEGER REFERENCES book_offers(id) ON DELETE CASCADE,
      payload_json TEXT, max_attempts INTEGER NOT NULL DEFAULT 5, created_at TEXT NOT NULL,
      dedupe_key TEXT UNIQUE, execution_generation INTEGER NOT NULL DEFAULT 0,
      acquisition_id TEXT REFERENCES lifecycle_acquisitions(id) ON DELETE SET NULL);
    CREATE TABLE job_executions(job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
      run_id TEXT NOT NULL UNIQUE, owner_token TEXT);
    CREATE TABLE job_commands(id INTEGER PRIMARY KEY,job_id INTEGER NOT NULL REFERENCES jobs(id),kind TEXT);
    CREATE TABLE operations(id TEXT PRIMARY KEY,kind TEXT NOT NULL,stage TEXT NOT NULL,input_json TEXT NOT NULL,
      status TEXT NOT NULL,due_ms INTEGER NOT NULL,updated_ms INTEGER NOT NULL,failures INTEGER NOT NULL DEFAULT 0,
      failure TEXT,wake_seq INTEGER NOT NULL DEFAULT 0,lease TEXT,state_json TEXT) WITHOUT ROWID;
    CREATE INDEX operations_due ON operations(kind,status,due_ms);
    CREATE INDEX operations_history ON operations(status,updated_ms);
    CREATE TRIGGER eviction_bindings BEFORE INSERT ON lifecycle_evictions
      WHEN NOT EXISTS (SELECT 1 FROM jobs WHERE id=NEW.job_id) BEGIN SELECT RAISE(ABORT,'Missing job'); END;
    CREATE TRIGGER eviction_job_delete BEFORE DELETE ON jobs WHEN EXISTS (
      SELECT 1 FROM lifecycle_evictions WHERE job_id=OLD.id) BEGIN SELECT RAISE(ABORT,'Bound'); END;
    CREATE TRIGGER eviction_job_update BEFORE UPDATE OF id ON jobs WHEN EXISTS (
      SELECT 1 FROM lifecycle_evictions WHERE job_id=OLD.id) BEGIN SELECT RAISE(ABORT,'Bound'); END;
    INSERT INTO lifecycle_installation VALUES (61);
    INSERT INTO lifecycle_transfer_sequence VALUES (0);
    INSERT INTO operation_cutover VALUES (1);
    PRAGMA foreign_keys=ON;`);
  return db;
}

// Previous snapshots retain the worker's original objects and journal.
export function previousDatabase(db: Database, path: string, from: 62|63|64|65|66 = 64) {
  db.run("VACUUM INTO ?",[path]);
  const old = new Database(path);
  old.exec("DROP TABLE lifecycle_engine_descriptors; DROP TABLE lifecycle_engine_facts; DROP TABLE lifecycle_engine_checkpoints; DROP TABLE lifecycle_engine_seen");
  if (from<66) old.exec("DROP TABLE lifecycle_engine_wakes; DROP TABLE lifecycle_engine_work");
  if (from<65) old.exec("DROP TABLE lifecycle_reported_defects; DROP TABLE lifecycle_shared_publications");
  if (from<64) old.exec("DROP TABLE video_playback_links");
  if (from===62) old.exec(`DROP TABLE lifecycle_playback_records;
    DROP TABLE lifecycle_source_observations;
    DROP TABLE lifecycle_publish_grants`);
  old.run("UPDATE lifecycle_installation SET revision=?", [from]);
  return old;
}
