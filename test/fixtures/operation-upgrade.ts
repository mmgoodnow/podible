import { Database } from "bun:sqlite";
import { openDatabase } from "../../src/db";

// Frozen here so current installations never create or write the retired tables.
const priorEngine = `
  CREATE TABLE lifecycle_engine_events (
    id INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
    at TEXT NOT NULL, event TEXT NOT NULL CHECK(json_valid(event)),
    state TEXT CHECK(json_valid(state)), decision TEXT CHECK(json_valid(decision)),
    facts TEXT CHECK(json_valid(facts)), metainfo BLOB,
    acquisition_id TEXT REFERENCES lifecycle_acquisitions(id), turn INTEGER,
    source_job_id INTEGER, target TEXT,
    UNIQUE(acquisition_id,turn),
    CHECK((acquisition_id IS NULL AND turn IS NULL)
      OR (acquisition_id IS NOT NULL AND turn IS NOT NULL AND turn>=0))
  ) STRICT;
  CREATE INDEX lifecycle_engine_history ON lifecycle_engine_events(source_job_id,target);
  CREATE TABLE lifecycle_engine_deliveries (
    acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions(id),
    release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    source_job_id INTEGER NOT NULL REFERENCES operations(receipt),
    event_id TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id),
    PRIMARY KEY(acquisition_id,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_dispatch ON lifecycle_engine_deliveries(source_job_id,acquisition_id);
  CREATE TABLE lifecycle_engine_terms (
    term TEXT NOT NULL, media TEXT NOT NULL, release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    page TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id),
    PRIMARY KEY(media,term,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_neighbors ON lifecycle_engine_terms(page,media,release_id);
  CREATE TABLE lifecycle_engine_readings (
    evidence TEXT PRIMARY KEY, event_id TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id)
  ) STRICT;`;

// Mirror revision 61's executable schema. Other tables are installed from
// the application's current DDL, retaining their old job foreign keys.
export function previous() {
  using source = openDatabase(":memory:");
  const db = new Database(":memory:");
  const ddl = source.query<{sql:string},[]>(`SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL
    AND tbl_name NOT IN ('operations','operation_receipts','sqlite_sequence',
      'lifecycle_playback_records','lifecycle_publish_grants','lifecycle_source_observations','video_playback_links',
      'lifecycle_reported_defects','lifecycle_shared_publications','lifecycle_engine_work','lifecycle_engine_wakes',
      'lifecycle_engine_pending','lifecycle_engine_clock','lifecycle_engine_targets','lifecycle_engine_receipts',
      'lifecycle_engine_deliveries','lifecycle_engine_terms','lifecycle_engine_readings',
      'lifecycle_engine_checkpoints','lifecycle_engine_facts','lifecycle_engine_descriptors','lifecycle_engine_seen')
    AND name <> 'eviction_bindings' ORDER BY rowid`).all();
  for (const {sql} of ddl) db.exec(sql.replaceAll("REFERENCES operations(receipt)", "REFERENCES jobs(id)"));
  db.exec(priorEngine.replaceAll("REFERENCES operations(receipt)", "REFERENCES jobs(id)"));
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

// Recreate the old installation using the fixture's observations of real
// worker calls. The converted database cannot read the fixture recorder.
export function previousDatabase(db: Database, path: string, from: 62|63|64|65|66|67 = 64) {
  db.run("VACUUM INTO ?",[path]);
  const old = new Database(path);
  old.exec(`PRAGMA foreign_keys=OFF;
    DROP TRIGGER IF EXISTS lifecycle_engine_unresolved;
    DROP TABLE lifecycle_engine_pending;
    DROP TABLE lifecycle_engine_targets;
    DROP TABLE lifecycle_engine_receipts;
    DROP TABLE lifecycle_engine_clock;
    DROP INDEX lifecycle_engine_dispatch;
    DROP INDEX lifecycle_engine_neighbors;
    ALTER TABLE lifecycle_engine_deliveries RENAME TO current_deliveries;
    ALTER TABLE lifecycle_engine_terms RENAME TO current_terms;
    ALTER TABLE lifecycle_engine_readings RENAME TO current_readings;`);
  old.exec(priorEngine);
  old.exec(`INSERT INTO lifecycle_engine_events
      (id,event_id,at,event,state,decision,facts,metainfo,acquisition_id,turn,source_job_id,target)
    SELECT id,event_id,at,event,state,decision,facts,metainfo,acquisition_id,turn,source_job_id,target FROM engine_trace;
    DROP TABLE engine_trace;
    INSERT INTO lifecycle_engine_terms SELECT * FROM current_terms;
    INSERT INTO lifecycle_engine_deliveries SELECT d.*,
      (SELECT e.event_id FROM lifecycle_engine_events e WHERE e.source_job_id=d.source_job_id
        AND EXISTS(SELECT 1 FROM json_each(e.decision,'$.changes') WHERE value->>'$.kind'='assign') LIMIT 1)
      FROM current_deliveries d;
    INSERT INTO lifecycle_engine_readings SELECT r.evidence,min(e.event_id) FROM current_readings r
      JOIN lifecycle_engine_events e ON e.event->'$.receipt.result.value'=r.reading GROUP BY r.evidence;
    DROP TABLE current_terms; DROP TABLE current_deliveries; DROP TABLE current_readings;`);
  if (from<67) old.exec("DROP TABLE lifecycle_engine_descriptors; DROP TABLE lifecycle_engine_facts; DROP TABLE lifecycle_engine_checkpoints; DROP TABLE lifecycle_engine_seen");
  if (from<66) old.exec("DROP TABLE lifecycle_engine_wakes; DROP TABLE lifecycle_engine_work");
  if (from<65) old.exec("DROP TABLE lifecycle_reported_defects; DROP TABLE lifecycle_shared_publications");
  if (from<64) old.exec("DROP TABLE video_playback_links");
  else old.exec("ALTER TABLE video_playback_links DROP COLUMN source_seal");
  if (from===62) old.exec(`DROP TABLE lifecycle_playback_records;
    DROP TABLE lifecycle_source_observations;
    DROP TABLE lifecycle_publish_grants`);
  old.run("UPDATE lifecycle_installation SET revision=?", [from]);
  return old;
}
