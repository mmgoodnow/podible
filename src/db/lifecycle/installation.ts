import type { Database } from "bun:sqlite";
import { publicationReviewSchema } from "@podible/lifecycle/publication-reviews";
import { installTestDemands } from "@podible/lifecycle/test-demands";
import { installCatalogSuspensions } from "./catalog";
import { installHandoffs } from "./job-links";

export const revision = 56;

export function markInstalled(db: Database) {
  if (!db.inTransaction) throw new Error("Lifecycle installation must be atomic");
  installCatalogSuspensions(db);
  installHandoffs(db);
  db.exec(publicationReviewSchema);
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
  if (versions.length !== 1 || versions[0]?.revision !== revision)
    throw new Error("Unsupported lifecycle installation. Prepare a copy before upgrading.");
  const required = ["lifecycle_release_sources","lifecycle_publication_reviews","lifecycle_removals","lifecycle_admissions","lifecycle_test_demands","lifecycle_rankings","lifecycle_recovery_operations","lifecycle_recovery_targets","lifecycle_selected_copies","lifecycle_selections",
    "lifecycle_reuse_operations","lifecycle_reuse_pending","lifecycle_reuse_layouts","lifecycle_reuse_plans","lifecycle_reuse_owners","lifecycle_reuse_defects",
    "lifecycle_transfer_custody","lifecycle_evictions","lifecycle_imports","operation_cutover","lifecycle_requests","lifecycle_job_handoffs",
    "lifecycle_choices","lifecycle_choice_parts","lifecycle_contributions","lifecycle_source_pairs"];
  const origins = ["lifecycle_version_origins","lifecycle_file_sources"];
  if (tables.has("lifecycle_version_transfers") || tables.has("lifecycle_version_releases") ||
      !db.query("SELECT 1 FROM pragma_table_info('lifecycle_selections') WHERE name='acquisition_id' AND type='TEXT'").get() ||
      !db.query("SELECT count(*) FROM pragma_table_xinfo('lifecycle_selected_copies') WHERE name IN ('target_id','acquisition_id') AND type='TEXT' HAVING count(*)=2").get() ||
      !db.query(`SELECT id FROM pragma_foreign_key_list('lifecycle_version_origins')
        WHERE "table"='lifecycle_source_pairs' AND "from"="to"
        GROUP BY id HAVING group_concat("from",',' ORDER BY seq)='acquisition_id,transfer_id,release_id'`).get() ||
      tables.has("lifecycle_choice_recovery") || tables.has("book_import_outputs") || tables.has("lifecycle_writer_destinations") ||
      !db.query("SELECT 1 FROM pragma_table_info('assets') WHERE name='contribution_id'").get() ||
      tables.has("torrent_keys") || !tables.has("lifecycle_transfer_sequence") ||
      !db.query("SELECT 1 FROM pragma_index_list('lifecycle_transfers') WHERE name='lifecycle_registration' AND \"unique\"=1").get() ||
      !db.query("SELECT 1 FROM lifecycle_transfer_sequence WHERE issued>=coalesce((SELECT max(registration_id) FROM lifecycle_transfers),0)").get() ||
      tables.has("tv_retention_evictions") || tables.has("retention_evictions") || tables.has("book_torrent_owners") ||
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
