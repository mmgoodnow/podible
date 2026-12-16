import type { Database } from "bun:sqlite";
import { AttemptStore } from "@podible/lifecycle/store";
import { hasPendingBookAdd } from "../../media/book-search";
import { validExecutionLink } from "../execution-link";
import { importItemRetirements } from "@podible/lifecycle/retirement";
import { indexRegistrationClaims } from "@podible/lifecycle/registration";
import { authorizationColumn, authorizationIndex, authorityColumn, coordinatorColumn, coverageColumn, installPendingSources, installVersionReleases, publisherColumn, reservationColumn } from "@podible/lifecycle/schema";
import { importAuthority } from "./authority";
import { classifyReservations, importAuthorizations } from "./acquisitions";
import { importDiscovery } from "./discovery";
import { upgradeSeedFiles } from "./seed-files";
import { installCatalogSuspensions } from "./catalog";
import { backfillFileProofs, importPendingSources } from "./file-proofs";
import { revision, usesLifecycle } from "./installation";
import { bindActivePublishers, bindPublishers, upgradeBatches } from "./publications";
import { hidePendingEditions, invalidActiveEditions } from "./book-editions";
import { BookVersions } from "./book-versions";
import { installHandoffs } from "./job-links";
import { importInlineChoices } from "./import-inline-choices";
import { stagePendingSingles } from "./import-parts";
import { installDestinations } from "./writer-destinations";

// Revision 5 had a snapshot column. Leave it untouched but never consult
// it. Only already-converted installations may receive this online upgrade.
export function upgradeInstallation(db: Database) {
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'").get()) return;
  const previous = () => db.query<{revision:number},[number]>("SELECT revision FROM lifecycle_installation WHERE revision>=5 AND revision<?").get(revision);
  if (!previous()) return;
  db.transaction(() => {
    const row = previous();
    if (!row) return;
    // Never certify a partial inventory by snapshotting the surviving rows.
    if (!db.query("SELECT 1 FROM pragma_table_info('lifecycle_versions') WHERE name='file_manifest'").get())
      db.exec("ALTER TABLE lifecycle_versions ADD COLUMN file_manifest TEXT");
    if (!db.query("SELECT 1 FROM pragma_table_info('lifecycle_versions') WHERE name='coordinator_id'").get())
      db.exec(`ALTER TABLE lifecycle_versions ADD COLUMN ${coordinatorColumn}`);
    const needsAuthority = !db.query("SELECT 1 FROM pragma_table_info('lifecycle_acquisitions') WHERE name='authority'").get();
    if (needsAuthority)
      db.exec(`ALTER TABLE lifecycle_acquisitions ADD COLUMN ${authorityColumn};
        ALTER TABLE lifecycle_acquisitions ADD COLUMN ${coverageColumn}`);
    if (!db.query("SELECT 1 FROM pragma_table_info('lifecycle_transfers') WHERE name='consumer_manifest'").get())
      db.exec("ALTER TABLE lifecycle_transfers ADD COLUMN consumer_manifest TEXT");
    if (row.revision < 11) upgradeBatches(db);
    if (!db.query("SELECT 1 FROM pragma_table_info('lifecycle_publications') WHERE name='publisher_id'").get())
      db.exec(`ALTER TABLE lifecycle_publications ADD COLUMN ${publisherColumn}`);
    if (row.revision < 13) upgradeToThirteen(db, row.revision);
    if (needsAuthority) importAuthority(db,"shared");
    upgradeSeedFiles(db);
    if (!db.query("SELECT 1 FROM pragma_table_info('lifecycle_publication_intents') WHERE name='publisher_id'").get())
      db.exec(`ALTER TABLE lifecycle_publication_intents ADD COLUMN ${publisherColumn}`);
    if (row.revision < 14) bindPublishers(db,true);
    if (row.revision < 16) {
      indexRegistrationClaims(db);
      importItemRetirements(db);
    }
    if (!db.query("SELECT 1 FROM pragma_table_info('lifecycle_origin_holds') WHERE name='expected_transfer'").get()) {
      installPendingSources(db);
      importPendingSources(db);
    }
    if (row.revision < 25) db.exec(`DROP VIEW IF EXISTS media_torrents;
      DROP VIEW IF EXISTS tv_active_episodes;
      DROP VIEW IF EXISTS tv_targets;
      DROP VIEW IF EXISTS movie_targets;
      DROP VIEW IF EXISTS managed_content_files;
      DROP VIEW IF EXISTS releases;
      DROP VIEW IF EXISTS asset_files;
      DROP VIEW IF EXISTS movie_versions;
      DROP VIEW IF EXISTS tv_versions;
      DROP VIEW IF EXISTS tv_version_file_episodes;
      DROP VIEW IF EXISTS tv_version_files;
      DROP VIEW IF EXISTS movie_version_files;`);
    if (row.revision < 26) restoreUnsettledDiscovery(db);
    if (row.revision < 27) {
      installHandoffs(db,true);
      importInlineChoices(db);
    }
    if (row.revision < 28) hidePendingEditions(db);
    if (row.revision < 29) stagePendingSingles(db);
    if (row.revision < 30) bindActivePublishers(db);
    if (row.revision < 32) installDestinations(db);
    db.run("UPDATE lifecycle_installation SET revision=? WHERE revision=?",[revision,row.revision]);
    if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
  }).immediate();
}

// Older workers closed discovery on every terminal error. Restore the
// reservation, not the job: only a subsequent request or retry may run it.
function restoreUnsettledDiscovery(db: Database) {
  const attempts = new AttemptStore(db);
  const rows = db.query<{id:string; checkpoint:string; finished_at:string; valid:number},[]>(`
    SELECT a.id,o.state_json AS checkpoint,a.finished_at,${validExecutionLink(false)} AS valid
    FROM lifecycle_acquisitions a JOIN jobs j ON j.acquisition_id=a.id
    JOIN job_executions e ON e.job_id=j.id JOIN operations o ON o.id=e.run_id
    WHERE a.status='finished' AND a.reason IN ('discovery','specific-discovery')
      AND a.id='discovery:'||j.id AND j.type='acquire' AND o.status='failed'
      AND o.state_json IS NOT NULL`).all();
  for (const row of rows) {
    if (!hasPendingBookAdd(row.checkpoint)) continue;
    if (!row.valid || attempts.authority(row.id) === "unknown")
      throw new Error("Cannot restore unsettled discovery without a valid owner");
    attempts.reopen(row.id,row.finished_at);
  }
}

function upgradeToThirteen(db: Database, previous: number) {
  db.exec(`DROP VIEW IF EXISTS book_torrent_bindings;
    DROP INDEX IF EXISTS book_attempt_per_transfer;
    DROP INDEX IF EXISTS ux_releases_info_hash;
    CREATE UNIQUE INDEX IF NOT EXISTS book_format_hash ON book_offers(info_hash,media_type);`);
  if (previous === 5) {
    installCatalogSuspensions(db);
    db.query("SELECT item_id FROM lifecycle_suspensions LIMIT 0").all();
    installVersionReleases(db);
    backfillFileProofs(db);
  }
  if (previous < 7) {
    db.exec(`ALTER TABLE lifecycle_acquisition_items ADD COLUMN ${reservationColumn}`);
    classifyReservations(db, "tv_attempt_keys");
  }
  if (previous < 10) {
    db.exec(`ALTER TABLE lifecycle_acquisitions ADD COLUMN ${authorizationColumn}; ${authorizationIndex};`);
    importAuthorizations(db,"tv_attempt_keys");
  }
  if (previous < 8) importDiscovery(db);
  for (const kind of ["movie","tv"]) {
    db.exec(`DROP VIEW IF EXISTS ${kind}_acquisition_downloads;
      DROP VIEW IF EXISTS ${kind}_acquisitions;`);
  }
  db.exec(`DROP VIEW IF EXISTS tv_request_episodes;
    DROP VIEW IF EXISTS tv_requests;
    DROP VIEW IF EXISTS movie_requests;
    DROP VIEW IF EXISTS book_requests;`);
  db.exec("DROP VIEW IF EXISTS manifestations");
  // Never re-elect a deliberately unpublished item or override a valid choice.
  const books = new BookVersions(db);
  for (const item of invalidActiveEditions(db)) books.publish(item);
}
