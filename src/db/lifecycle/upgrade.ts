import type { Database } from "bun:sqlite";
import { authorizationColumn, authorizationIndex, installVersionReleases, reservationColumn } from "@podible/lifecycle/schema";
import { classifyReservations, importAuthorizations } from "./acquisitions";
import { importDiscovery } from "./discovery";
import { installCatalogSuspensions } from "./catalog";
import { backfillFileProofs } from "./file-proofs";
import { revision, usesLifecycle } from "./installation";
import { upgradeBatches } from "./publications";
import { invalidActiveEditions } from "./book-editions";
import { BookVersions } from "./book-versions";

// Revision 5 had a snapshot column. Leave it untouched but never consult
// it. Only already-converted installations may receive this online upgrade.
export function upgradeInstallation(db: Database) {
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'").get()) return;
  const previous = () => db.query<{revision:number},[]>("SELECT revision FROM lifecycle_installation WHERE revision BETWEEN 5 AND 12").get();
  if (!previous()) return;
  db.transaction(() => {
    const row = previous();
    if (!row) return;
    db.exec(`DROP VIEW IF EXISTS book_torrent_bindings;
      DROP INDEX IF EXISTS book_attempt_per_transfer;
      DROP INDEX IF EXISTS ux_releases_info_hash;
      CREATE UNIQUE INDEX IF NOT EXISTS book_format_hash ON book_offers(info_hash,media_type);`);
    if (row.revision === 5) {
      installCatalogSuspensions(db);
      db.query("SELECT item_id FROM lifecycle_suspensions LIMIT 0").all();
      installVersionReleases(db);
      backfillFileProofs(db);
    }
    if (row.revision < 7) {
      db.exec(`ALTER TABLE lifecycle_acquisition_items ADD COLUMN ${reservationColumn}`);
      classifyReservations(db, "tv_attempt_keys");
    }
    if (row.revision < 10) {
      db.exec(`ALTER TABLE lifecycle_acquisitions ADD COLUMN ${authorizationColumn}; ${authorizationIndex};`);
      importAuthorizations(db,"tv_attempt_keys");
    }
    if (row.revision < 8) importDiscovery(db);
    for (const kind of ["movie","tv"]) {
      db.exec(`DROP VIEW IF EXISTS ${kind}_acquisition_downloads;
        DROP VIEW IF EXISTS ${kind}_acquisitions;`);
    }
    db.exec(`DROP VIEW IF EXISTS tv_request_episodes;
      DROP VIEW IF EXISTS tv_requests;
      DROP VIEW IF EXISTS movie_requests;
      DROP VIEW IF EXISTS book_requests;`);
    if (row.revision < 11) upgradeBatches(db);
    db.exec("DROP VIEW IF EXISTS manifestations");
    // Never re-elect a deliberately unpublished item or override a valid choice.
    const books = new BookVersions(db);
    for (const item of invalidActiveEditions(db)) books.publish(item);
    db.run("UPDATE lifecycle_installation SET revision=? WHERE revision=?",[revision,row.revision]);
    if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
  }).immediate();
}
