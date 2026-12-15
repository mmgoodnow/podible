import type { Database } from "bun:sqlite";
import { installVersionReleases } from "@podible/lifecycle/schema";
import { installCatalogSuspensions } from "./catalog";
import { backfillFileProofs } from "./file-proofs";
import { usesLifecycle } from "./installation";

// Revision 5 had a snapshot column. Leave it untouched but never consult
// it. Only already-converted installations may receive this online upgrade.
export function upgradeInstallation(db: Database) {
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'").get()) return;
  const previous = () => db.query("SELECT 1 FROM lifecycle_installation WHERE revision=5").get();
  if (!previous()) return;
  db.transaction(() => {
    if (!previous()) return;
    installCatalogSuspensions(db);
    db.query("SELECT item_id FROM lifecycle_suspensions LIMIT 0").all();
    installVersionReleases(db);
    backfillFileProofs(db);
    db.exec("UPDATE lifecycle_installation SET revision=6 WHERE revision=5");
    if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
  }).immediate();
}
