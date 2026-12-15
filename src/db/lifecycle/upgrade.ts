import type { Database } from "bun:sqlite";
import { installVersionReleases, reservationColumn } from "@podible/lifecycle/schema";
import { classifyReservations } from "./acquisitions";
import { importDiscovery } from "./discovery";
import { installCatalogSuspensions } from "./catalog";
import { backfillFileProofs } from "./file-proofs";
import { usesLifecycle } from "./installation";

// Revision 5 had a snapshot column. Leave it untouched but never consult
// it. Only already-converted installations may receive this online upgrade.
export function upgradeInstallation(db: Database) {
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'").get()) return;
  const previous = () => db.query<{revision:number},[]>("SELECT revision FROM lifecycle_installation WHERE revision IN (5,6,7)").get();
  if (!previous()) return;
  db.transaction(() => {
    const row = previous();
    if (!row) return;
    if (row.revision === 5) {
      installCatalogSuspensions(db);
      db.query("SELECT item_id FROM lifecycle_suspensions LIMIT 0").all();
      installVersionReleases(db);
      backfillFileProofs(db);
    }
    if (row.revision < 7) {
      db.exec(`ALTER TABLE lifecycle_acquisition_items ADD COLUMN ${reservationColumn}`);
      classifyReservations(db);
    }
    importDiscovery(db);
    db.exec("UPDATE lifecycle_installation SET revision=8 WHERE revision IN (5,6,7)");
    if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
  }).immediate();
}
