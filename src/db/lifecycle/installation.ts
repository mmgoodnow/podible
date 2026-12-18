import { installCheckpoints, migrateCheckpoints } from "@podible/lifecycle/schema";
import type { Database } from "bun:sqlite";
import { InventoryStore, migrateDecisions } from "@podible/lifecycle/store";
import { migrateEvictions } from "./evictions";
import { installCatalogSuspensions } from "./catalog";
import { installHandoffs } from "./job-links";
import { migrateMovieCheckpoints } from "../operations";

import { installTestDemands } from "@podible/lifecycle/test-demands";

import { migrateRegistrationJournal } from "@podible/lifecycle/registration";

export const revision = 44;

export function upgradeInventory(db: Database, prior: number) {
  if (!db.inTransaction) throw new Error("Inventory upgrade requires a transaction");
  if (prior < 39) {
    migrateDecisions(db);
    InventoryStore.migrateCustody(db);
    migrateEvictions(db);
  }
  migrateMovieCheckpoints(db);
  if (prior < 40) {
    installCheckpoints(db);
    migrateCheckpoints(db);
  }
  if (prior < 41) InventoryStore.migrateLayouts(db);
  if (prior < 42) installTestDemands(db);
  if (prior < 43) migrateRegistrationJournal(db);
  if (db.query("PRAGMA foreign_key_check").get()) throw new Error("Broken inventory reference");
}

export function markInstalled(db: Database) {
  if (!db.inTransaction) throw new Error("Lifecycle installation must be atomic");
  installCatalogSuspensions(db);
  installHandoffs(db);
  migrateRegistrationJournal(db);
  installTestDemands(db);
  db.exec("CREATE TABLE lifecycle_installation(revision INTEGER NOT NULL) STRICT");
  db.run("INSERT INTO lifecycle_installation VALUES (?)",[revision]);
}

// Reject an unprepared installation before changing journal mode.
export function requireCurrentInstallation(db: Database) {
  const tables = new Set(db.query<{name:string},[]>("SELECT name FROM sqlite_schema WHERE type='table'").all().map(row => row.name));
  if (!tables.has("lifecycle_installation"))
    throw new Error("Missing lifecycle installation. Use the matching Podible build for this database.");
  const versions = db.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
  const upgradable = (n:number | undefined): n is number => n !== undefined && Number.isInteger(n) && n >= 38 && n < revision;
  if (versions.length === 1 && upgradable(versions[0]!.revision) && !db.inTransaction) {
    // The worker and HTTP server may both see the old revision. Re-read under the writer lock.
    db.transaction(() => {
      const prior = db.query<{revision:number},[]>("SELECT revision FROM lifecycle_installation").get()?.revision;
      if (upgradable(prior)) {
        upgradeInventory(db, prior);
        db.run("UPDATE lifecycle_installation SET revision=? WHERE revision=?",[revision,prior]);
      }
      requireCurrentInstallation(db);
    }).immediate();
    return;
  }
  if (versions.length !== 1 || versions[0]?.revision !== revision)
    throw new Error("Unsupported lifecycle installation. Prepare a copy before upgrading.");
  const required = ["lifecycle_removals","lifecycle_admissions","lifecycle_test_demands","lifecycle_rankings","lifecycle_recovery_operations","lifecycle_recovery_targets","lifecycle_selected_copies","lifecycle_selections",
    "lifecycle_reuse_operations","lifecycle_reuse_pending","lifecycle_reuse_layouts","lifecycle_reuse_plans","lifecycle_reuse_owners","lifecycle_reuse_defects",
    "lifecycle_transfer_custody","lifecycle_evictions","lifecycle_imports","operation_cutover","lifecycle_requests","lifecycle_job_handoffs","book_import_outputs",
    "lifecycle_choices","lifecycle_choice_parts","lifecycle_choice_recovery","lifecycle_writer_destinations","lifecycle_source_pairs"];
  const origins = ["lifecycle_version_transfers","lifecycle_version_releases","lifecycle_file_sources"];
  if (tables.has("tv_retention_evictions") || tables.has("retention_evictions") || tables.has("book_torrent_owners") ||
      !db.query("SELECT 1 FROM pragma_table_info('lifecycle_acquisitions') WHERE name='decision_json'").get() ||
      !db.query("SELECT 1 FROM pragma_table_info('lifecycle_transfers') WHERE name='ownership_tag'").get() ||
      !db.query("SELECT 1 FROM pragma_table_info('lifecycle_transfers') WHERE name='layout_json'").get() ||
      !db.query("SELECT 1 FROM sqlite_schema WHERE name='retention_tv_job' AND type='index'").get() ||
      !db.query(`SELECT 1 FROM pragma_index_list('lifecycle_removals')
        WHERE name='lifecycle_removal_owner' AND "unique"=1 AND partial=1`).get() ||
      !db.query(`SELECT 1 FROM pragma_foreign_key_list('tv_episode_absences')
        WHERE "from"='eviction_id' AND "table"='lifecycle_evictions'`).get() ||
      !db.query("SELECT 1 FROM pragma_table_info('movie_request_keys') WHERE name='request_key'").get() ||
      required.some(table => !tables.has(table)) || origins.some(table =>
      !db.query("SELECT 1 FROM pragma_table_info(?) WHERE name='part' AND pk=?").get(table,table==="lifecycle_file_sources" ? 0 : 3)))
    throw new Error("Incomplete lifecycle installation");
}
