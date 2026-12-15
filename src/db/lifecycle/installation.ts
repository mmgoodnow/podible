import type { Database } from "bun:sqlite";
import { installCatalogSuspensions } from "./catalog";
import { installHandoffs } from "./job-links";

export const revision = 26;

export function markInstalled(db: Database) {
  if (!db.inTransaction) throw new Error("Lifecycle installation must be atomic");
  installCatalogSuspensions(db);
  installHandoffs(db);
  db.exec("CREATE TABLE lifecycle_installation(revision INTEGER NOT NULL) STRICT");
  db.run("INSERT INTO lifecycle_installation VALUES (?)",[revision]);
}

// Never choose a writer based on an individual family's tables. In particular,
// an offline inventory conversion is not a writable application installation.
export function usesLifecycle(db: Database) {
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_requests'").get()) return false;
  const versions = db.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
  if (versions.length !== 1 || versions[0]?.revision !== revision) throw new Error("Unsupported lifecycle installation");
  return true;
}
