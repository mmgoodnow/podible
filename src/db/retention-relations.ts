import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./lifecycle/installation";

/** Preview and commit must see the same consumers. Keep unknown tables in
 * the audit. The converted projections expose catalog file IDs and job IDs,
 * not the namespaced IDs in the backing tables. */
export function retentionRelations(db: Database) {
  const converted = usesLifecycle(db);
  const names = db.query<{ name: string }, []>(`SELECT name FROM sqlite_schema
    WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY name LIMIT 257`).all();
  if (names.length > 256) throw new Error("Retention reference schema exceeds budget");
  if (!converted) return names;
  const projections = ["movie_acquisitions", "tv_acquisitions", "managed_content_files",
    "asset_files", "lifecycle_seed_consumers"];
  for (const name of projections) {
    if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='view' AND name=?").get(name))
      throw new Error("Retention projection is missing: " + name);
  }
  return names.filter(({ name }) => name !== "lifecycle_acquisitions" && name !== "lifecycle_transfer_files")
    .concat(projections.map(name => ({ name })));
}
