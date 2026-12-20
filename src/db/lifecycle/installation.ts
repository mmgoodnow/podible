import { readFileSync } from "node:fs";
import { migrateContributions, migrateReleaseSources } from "@podible/lifecycle/contributions";
import { ChoiceStore } from "@podible/lifecycle/coordination";
import { installCheckpoints, migrateCheckpoints } from "@podible/lifecycle/schema";
import type { Database } from "bun:sqlite";
import { AttemptStore, InventoryStore, LifecycleStore, migrateDecisions } from "@podible/lifecycle/store";
import { migrateEvictions } from "./evictions";
import { installCatalogSuspensions } from "./catalog";
import { installHandoffs } from "./job-links";
import { migrateMovieCheckpoints, migrateRegistrationCheckpoints } from "../operations";

import { installTestDemands } from "@podible/lifecycle/test-demands";

import { migrateRegistrationJournal } from "@podible/lifecycle/registration";

import { PublicationReviews, publicationReviewSchema } from "@podible/lifecycle/publication-reviews";
import { intentSchema, repairSchema } from "../../library/quality-intent";

import { migrateSelectionIdentities } from "@podible/lifecycle/selections";
import { migrateScreenPublications } from "./publication-upgrade";
export const revision = 56;

function migrateOutputs(db:Database) {
  if (db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_contributions'").get()) return;
  const producers = db.query<{job_id:number},[]>("SELECT job_id FROM book_import_outputs").all();
  migrateContributions(db,producers.map(row=>row.job_id));
  db.exec(`ALTER TABLE assets ADD COLUMN contribution_id INTEGER REFERENCES lifecycle_contributions(id) ON DELETE SET NULL;
    CREATE UNIQUE INDEX asset_contribution ON assets(contribution_id);
    UPDATE assets SET contribution_id=c.id FROM book_import_outputs o
      JOIN lifecycle_contributions c ON c.job_id=o.job_id WHERE assets.id=o.asset_id;`);
  if (db.query(`SELECT job_id,asset_id FROM book_import_outputs EXCEPT
      SELECT c.job_id,a.id FROM assets a JOIN lifecycle_contributions c ON c.id=a.contribution_id
      JOIN jobs j ON j.id=c.job_id AND j.acquisition_id=c.acquisition_id`).get())
    throw Error("Incomplete contribution history");
  db.exec("DROP TABLE book_import_outputs");
}

function migratePublicationReviews(db: Database) {
  if (!db.inTransaction) throw Error("Publication review migration must be atomic");
  db.exec(publicationReviewSchema);
  const reviews = new PublicationReviews(db, () => {});
  const rows = db.query<{key:string;value_json:string;updated_at:string},[]>(`
    SELECT key,value_json,updated_at FROM app_state
    WHERE key GLOB 'book-quality-upgrade:*' OR key GLOB 'book-quality-repair:*'`).all();
  for (const row of rows) {
    const purpose = row.key.startsWith("book-quality-repair:") ? "repair" : "upgrade";
    const schema = purpose === "repair" ? repairSchema : intentSchema;
    const { candidateId, media, bookId } = schema.parse(JSON.parse(row.value_json));
    if (row.key !== "book-quality-" + purpose + ":" + candidateId)
      throw Error("Publication review candidate mismatch");
    reviews.restore("book:"+candidateId,media+":"+bookId,purpose,row.value_json,row.updated_at);
    db.run("DELETE FROM app_state WHERE key=?", [row.key]);
  }
}

function migrateRegistrations(db: Database) {
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='torrent_keys'").get()) return;
  InventoryStore.migrateRegistrations(db);
  const catalog = readFileSync(new URL("../catalog.sql", import.meta.url), "utf8");
  const pack = catalog.match(/CREATE TABLE tv_acquisition_pack_evidence [^;]+;/)?.[0];
  const rejections = catalog.match(/CREATE TABLE tv_acquisition_rejections [^;]+;/)?.[0];
  if (!pack || !rejections) throw new Error("Missing registration schema");
  db.exec(`ALTER TABLE tv_acquisition_pack_evidence RENAME TO old_pack_evidence;
    ALTER TABLE tv_acquisition_rejections RENAME TO old_rejections;
    ${pack}
    ${rejections}
    INSERT INTO tv_acquisition_pack_evidence SELECT torrent_id,source_json FROM old_pack_evidence;
    INSERT INTO tv_acquisition_rejections
      SELECT acquisition_id,attempt_key,torrent_id,offer_key,episode_ids_json FROM old_rejections;
    DROP TABLE old_pack_evidence;
    DROP TABLE old_rejections;`);
  db.exec("DROP TRIGGER IF EXISTS delete_torrent_transfer; DROP TABLE torrent_keys");
}

function upgradeInventory(db: Database, prior: number) {
  if (!db.inTransaction) throw new Error("Inventory upgrade requires a transaction");
  if (prior < 55) InventoryStore.migrateVersionOrigins(db);
  if (prior < 39) {
    migrateDecisions(db);
    InventoryStore.migrateCustody(db);
    migrateEvictions(db);
  }
  migrateRegistrations(db);
  if (prior < 46) AttemptStore.migrateRetainedRegistrations(db);
  if (prior < 44) migrateMovieCheckpoints(db);
  if (prior < 40) {
    installCheckpoints(db);
    migrateCheckpoints(db);
  }
  if (prior < 41) InventoryStore.migrateLayouts(db);
  if (prior < 42) installTestDemands(db);
  if (prior < 43) migrateRegistrationJournal(db);
  if (prior < 47) new LifecycleStore(db).migrateStagedPublications();
  if (prior < 48 && db.query("SELECT 1 FROM app_state WHERE key GLOB 'book-audio-edition*' LIMIT 1").get())
    throw Error("Legacy performance requests require conversion before upgrade");
  if (prior < 49) migratePublicationReviews(db);
  migrateReleaseSources(db);
  if (prior < 50) migrateOutputs(db);
  if (prior < 51) ChoiceStore.migrateMultipart(db);
  if (prior >= 45 && prior < 52) InventoryStore.migrateOpaqueRegistrations(db);
  if (prior < 53) migrateRegistrationCheckpoints(db);
  if (prior < 56) {
    migrateSelectionIdentities(db);
    if (prior === 38) migrateScreenPublications(db);
    new LifecycleStore(db).migratePublicationPins();
  }
  if (db.query("PRAGMA foreign_key_check").get()) throw new Error("Broken inventory reference");
}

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
