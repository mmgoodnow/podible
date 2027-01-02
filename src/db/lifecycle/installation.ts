import { defectFactsSchema } from "@podible/lifecycle/defect-facts";
import { sharedPublicationSchema } from "@podible/lifecycle/shared-publications";
import { engineWorkSchema, checkpointSchema } from "@podible/lifecycle/engine-work";
import { engineCommitSchema } from "@podible/lifecycle/engine-commit";
import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { publicationReviewSchema } from "@podible/lifecycle/publication-reviews";
import { installTestDemands } from "@podible/lifecycle/test-demands";
import { installCatalogSuspensions } from "./catalog";
import { installHandoffs } from "./reservations";

export const revision = 69;
export const decisionFactsSchema = defectFactsSchema + sharedPublicationSchema;

// Assign the Plex destination before the first external write. The same
// physical link can serve several independently selected items.
export const videoLinkSchema = `
  CREATE TABLE IF NOT EXISTS video_playback_links(
    version_id TEXT NOT NULL, item_id TEXT NOT NULL, file_id TEXT NOT NULL,
    relative_path TEXT NOT NULL, seal TEXT NOT NULL, source_seal TEXT,
    PRIMARY KEY(version_id,item_id,file_id),
    FOREIGN KEY(version_id,item_id,file_id) REFERENCES lifecycle_version_files ON DELETE CASCADE
  ) STRICT;
  CREATE INDEX IF NOT EXISTS video_link_members ON video_playback_links(relative_path);
`;

export function markInstalled(db: Database) {
  if (!db.inTransaction) throw new Error("Lifecycle installation must be atomic");
  installCatalogSuspensions(db);
  installHandoffs(db);
  db.exec(engineWorkSchema + checkpointSchema);
  db.exec(engineCommitSchema);
  db.exec(decisionFactsSchema);
  db.exec(videoLinkSchema);
  db.exec(publicationReviewSchema);
  installTestDemands(db);
  db.exec("CREATE TABLE lifecycle_installation(revision INTEGER NOT NULL) STRICT");
  typedRun(db, dbSql.insertInto("lifecycle_installation").values({ revision }));
}

// Reject an unprepared installation before changing journal mode.
export function requireCurrentInstallation(db: Database, expected = revision) {
  const tables = new Set(typedAll(db, sql<{name:string}>`SELECT name FROM sqlite_schema WHERE type='table'`).map(row => row.name));
  if (!tables.has("lifecycle_installation"))
    throw new Error("Missing lifecycle installation. Use the matching Podible build for this database.");
  const versions = typedAll(db, dbSql.selectFrom("lifecycle_installation").select("revision").limit(2));
  if (versions.length !== 1 || versions[0]?.revision !== expected)
    throw new Error("Unsupported lifecycle installation. Prepare a copy before upgrading.");
  if (expected >= 62 && (tables.has("jobs") || tables.has("job_executions") || tables.has("job_commands") ||
      !typedGet(db, sql`SELECT 1 FROM pragma_table_info('operations') WHERE name='receipt' AND pk=1`) ||
      !typedGet(db, sql`SELECT count(*) FROM pragma_table_info('operations')
        WHERE name IN ('id','created_at','book_id','release_id','acquisition_id','dedupe_key','generation','max_attempts')
        HAVING count(*)=8`) ||
      !typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='view' AND name='operation_receipts'`)))
    throw Error("Incomplete operation installation");
  const required = ["lifecycle_engine_terms","lifecycle_engine_readings","lifecycle_engine_deliveries","lifecycle_release_sources","lifecycle_publication_reviews","lifecycle_removals","lifecycle_admissions","lifecycle_test_demands","lifecycle_rankings","lifecycle_recovery_operations","lifecycle_recovery_targets","lifecycle_selected_copies","lifecycle_selections",
    "lifecycle_reuse_operations","lifecycle_reuse_pending","lifecycle_reuse_plans","lifecycle_reuse_owners","lifecycle_reuse_defects",
    "lifecycle_transfer_custody","lifecycle_evictions","lifecycle_imports","operation_cutover","lifecycle_requests","lifecycle_job_handoffs",
    "lifecycle_choices","lifecycle_choice_parts","lifecycle_contributions","lifecycle_source_pairs"];
  if (expected >= 63) required.push("lifecycle_publish_grants","lifecycle_playback_records","lifecycle_source_observations");
  if (expected >= 64) required.push("video_playback_links");
  if (expected >= 65) required.push("lifecycle_reported_defects","lifecycle_shared_publications");
  if (expected >= 66) required.push("lifecycle_engine_work","lifecycle_engine_wakes");
  if (expected >= 67) required.push("lifecycle_engine_checkpoints","lifecycle_engine_facts","lifecycle_engine_descriptors","lifecycle_engine_seen");
  if (expected >= 69 && !typedGet(db,sql`SELECT 1 FROM pragma_table_info('video_playback_links') WHERE name='source_seal'`))
    throw Error("Incomplete playback link storage");
  if (expected >= 68) {
    required.push("lifecycle_engine_pending","lifecycle_engine_targets","lifecycle_engine_receipts","lifecycle_engine_clock");
    if (tables.has("lifecycle_engine_events") ||
        !typedGet(db,sql`SELECT 1 FROM pragma_table_info('lifecycle_engine_readings') WHERE name='reading'`) ||
        typedGet(db,sql`SELECT 1 FROM pragma_table_info('lifecycle_engine_deliveries') WHERE name='event_id'`))
      throw Error("Incomplete engine storage upgrade");
  } else if (!typedGet(db, sql`SELECT count(*) FROM pragma_table_info('lifecycle_engine_events')
        HAVING sum(name='acquisition_id' AND type='TEXT')=1 AND sum(name='turn')=1 AND sum(name='job_id')=0`))
    throw Error("Incomplete lifecycle installation");
  const origins = ["lifecycle_version_origins","lifecycle_file_sources"];
  if (tables.has("lifecycle_version_transfers") || tables.has("lifecycle_version_releases") ||
      !typedGet(db, sql`SELECT 1 FROM pragma_table_info('lifecycle_selections') WHERE name='acquisition_id' AND type='TEXT'`) ||
      !typedGet(db, sql`SELECT count(*) FROM pragma_table_xinfo('lifecycle_selected_copies') WHERE name IN ('target_id','acquisition_id') AND type='TEXT' HAVING count(*)=2`) ||
      !typedGet(db, sql`SELECT id FROM pragma_foreign_key_list('lifecycle_version_origins')
        WHERE "table"='lifecycle_source_pairs' AND "from"="to"
        GROUP BY id HAVING group_concat("from",',' ORDER BY seq)='acquisition_id,transfer_id,release_id'`) ||
      tables.has("lifecycle_choice_recovery") || tables.has("book_import_outputs") || tables.has("lifecycle_writer_destinations") ||
      !typedGet(db, sql`SELECT 1 FROM pragma_table_info('assets') WHERE name='contribution_id'`) ||
      tables.has("torrent_keys") || !tables.has("lifecycle_transfer_sequence") ||
      !typedGet(db, sql`SELECT 1 FROM pragma_index_list('lifecycle_transfers') WHERE name='lifecycle_registration' AND "unique"=1`) ||
      !typedGet(db, sql`SELECT 1 FROM lifecycle_transfer_sequence WHERE issued>=coalesce((SELECT max(registration_id) FROM lifecycle_transfers),0)`) ||
      tables.has("tv_retention_evictions") || tables.has("retention_evictions") || tables.has("book_torrent_owners") ||
      !typedGet(db, sql`SELECT 1 FROM pragma_table_info('lifecycle_acquisitions') WHERE name='decision_json'`) ||
      !typedGet(db, sql`SELECT 1 FROM pragma_table_info('lifecycle_transfers') WHERE name='ownership_tag'`) ||
      !typedGet(db, sql`SELECT 1 FROM pragma_table_info('lifecycle_transfers') WHERE name='layout_json'`) ||
      !typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE name='retention_tv_job' AND type='index'`) ||
      !typedGet(db, sql`SELECT 1 FROM pragma_index_list('lifecycle_removals')
        WHERE name='lifecycle_removal_owner' AND "unique"=1 AND partial=1`) ||
      !typedGet(db, sql`SELECT 1 FROM pragma_foreign_key_list('tv_episode_absences')
        WHERE "from"='eviction_id' AND "table"='lifecycle_evictions'`) ||
      !typedGet(db, sql`SELECT 1 FROM pragma_table_info('movie_request_keys') WHERE name='request_key'`) ||
      required.some(table => !tables.has(table)) || origins.some(table =>
      !typedGet(db, sql`SELECT 1 FROM pragma_table_info(${table}) WHERE name='part' AND pk=${table==="lifecycle_file_sources" ? 0 : 3}`)))
    throw new Error("Incomplete lifecycle installation");
}
