import type { Database } from "bun:sqlite";
import { installCatalogSuspensions } from "./catalog";
import { installHandoffs } from "./job-links";

export const revision = 38;

export function markInstalled(db: Database) {
  if (!db.inTransaction) throw new Error("Lifecycle installation must be atomic");
  installCatalogSuspensions(db);
  installHandoffs(db);
  db.exec("CREATE TABLE lifecycle_installation(revision INTEGER NOT NULL) STRICT");
  db.run("INSERT INTO lifecycle_installation VALUES (?)",[revision]);
}

// Reject an unprepared installation before changing journal mode.
export function requireCurrentInstallation(db: Database) {
  const tables = new Set(db.query<{name:string},[]>("SELECT name FROM sqlite_schema WHERE type='table'").all().map(row => row.name));
  if (!tables.has("lifecycle_installation"))
    throw new Error("Missing lifecycle installation. Use the matching Podible build for this database.");
  const versions = db.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
  if (versions.length !== 1 || versions[0]?.revision !== revision)
    throw new Error("Unsupported lifecycle installation. Prepare a copy before upgrading.");
  const required = ["lifecycle_imports","operation_cutover","lifecycle_requests","lifecycle_job_handoffs","book_import_outputs",
    "lifecycle_choices","lifecycle_choice_parts","lifecycle_choice_recovery","lifecycle_writer_destinations","lifecycle_source_pairs"];
  const origins = ["lifecycle_version_transfers","lifecycle_version_releases","lifecycle_file_sources"];
  if (tables.has("tv_retention_evictions") || !tables.has("retention_evictions") ||
      !db.query("SELECT 1 FROM sqlite_schema WHERE name='retention_tv_job' AND type='index'").get() ||
      !db.query(`SELECT 1 FROM pragma_foreign_key_list('tv_episode_absences')
        WHERE "from"='eviction_id' AND "table"='retention_evictions'`).get() ||
      !db.query("SELECT 1 FROM pragma_table_info('movie_request_keys') WHERE name='request_key'").get() ||
      required.some(table => !tables.has(table)) || origins.some(table =>
      !db.query("SELECT 1 FROM pragma_table_info(?) WHERE name='part' AND pk=?").get(table,table==="lifecycle_file_sources" ? 0 : 3)))
    throw new Error("Incomplete lifecycle installation");
}
