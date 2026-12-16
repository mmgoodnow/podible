import { destinationSchema } from "@podible/lifecycle/schema";
import type { Database } from "bun:sqlite";
import { revision, usesLifecycle } from "./installation";
import { importDestinations } from "./writer-destinations";

// Only the deployed cutover schema and the current schema can open in place.
export const cutoverRevision = 31;
export function installedRevision(db: Database) {
  const rows = db.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
  const value = rows[0]?.revision;
  if (rows.length !== 1 || (value !== cutoverRevision && value !== revision))
    throw new Error("Unsupported lifecycle installation");
  const required = ["operation_cutover","lifecycle_requests","lifecycle_job_handoffs","book_import_outputs",
    "lifecycle_choices","lifecycle_choice_parts","lifecycle_choice_recovery"];
  const tables = new Set(db.query<{name:string},[]>("SELECT name FROM sqlite_schema WHERE type='table'").all().map(row => row.name));
  if (!required.every(name => tables.has(name)) || tables.has("lifecycle_writer_destinations") !== (value === revision))
    throw new Error("Incomplete lifecycle installation");
  return value;
}

export function upgradeInstallation(db: Database) {
  if (installedRevision(db) === revision) return;
  db.transaction(() => {
    if (installedRevision(db) === revision) return;
    db.exec(destinationSchema);
    importDestinations(db);
    db.run("UPDATE lifecycle_installation SET revision=? WHERE revision=?", [revision, cutoverRevision]);
    if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
  }).immediate();
}
