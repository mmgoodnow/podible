import { mkdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { Database } from "bun:sqlite";
import { indexDecisions, installLifecycle } from "@podible/lifecycle/schema";
import { markInstalled, usesLifecycle } from "./db/lifecycle/installation";
import { installDestinations } from "./db/lifecycle/writer-destinations";
import { upgradeInstallation } from "./db/lifecycle/upgrade";
import { installHandoffs } from "./db/lifecycle/job-links";
import { indexReuseOffers } from "./db/reuse-offers";

export function nowIso(): string {
  return new Date().toISOString();
}

export function openDatabase(dbPath: string): Database {
  mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new Database(dbPath, { create: true });
  try {
    db.exec("PRAGMA busy_timeout = 2000;");
    initializeApplication(db);
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

// The web server and worker can race on first boot. Never infer a fresh
// install from an empty catalog, an absent marker, or a partial conversion.
export function initializeApplication(db: Database) {
  db.exec("PRAGMA foreign_keys = ON;");
  const empty = () => !db.query("SELECT 1 FROM sqlite_schema LIMIT 1").get();
  // Journal mode is persistent. Don't even change that on a legacy backup.
  if (!empty() && !db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'").get())
    throw new Error("Missing lifecycle installation. Stage a closed backup with the offline lifecycle converter before starting Podible.");
  db.exec("PRAGMA journal_mode = WAL;");
  if (empty()) {
    const schema = readFileSync(new URL("./db/catalog.sql", import.meta.url), "utf8");
    db.transaction(() => {
      if (!empty()) return;
      installLifecycle(db);
      db.exec(schema);
      // This baseline already includes the finalized job journal and the
      // complete historical migration series through the last legacy release.
      db.run(`WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<74)
        INSERT INTO schema_migrations(id,applied_at) SELECT n,? FROM ids`, [nowIso()]);
      markInstalled(db);
      installDestinations(db);
    }).immediate();
  }
  upgradeInstallation(db);
  if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
  indexDecisions(db);
  installHandoffs(db);
  indexReuseOffers(db);
}

/** Finalize an empty schema, or the schema of a staged historical database. */
export function finalizeJobJournalMigration(db: Database): void {
  if (db.query("SELECT id FROM schema_migrations WHERE id = 34").get()) return;
  db.transaction(() => {
    const missing = db.query("SELECT id FROM jobs WHERE id NOT IN (SELECT job_id FROM job_executions) LIMIT 1").get();
    if (missing) throw new Error("Cannot drop job lifecycle before journal migration completes");
    db.exec(`DROP INDEX IF EXISTS idx_jobs_status_next_created;
      ALTER TABLE jobs DROP COLUMN status;
      ALTER TABLE jobs DROP COLUMN error;
      ALTER TABLE jobs DROP COLUMN attempt_count;
      ALTER TABLE jobs DROP COLUMN next_run_at;
      ALTER TABLE jobs DROP COLUMN updated_at;
      INSERT INTO schema_migrations VALUES (34, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));`);
  })();
}
