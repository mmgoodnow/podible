import type { Database } from "bun:sqlite";

// Never choose a writer based on an individual family's tables. In particular,
// an offline inventory conversion is not a writable application installation.
export function usesLifecycle(db: Database) {
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_requests'").get()) return false;
  const version = db.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation").get();
  if (version?.revision !== 4) throw new Error("Unsupported lifecycle installation");
  return true;
}
