import { destinationSchema } from "@podible/lifecycle/schema";
import type { Database } from "bun:sqlite";
import { revision, usesLifecycle } from "./installation";
import { importDestinations } from "./writer-destinations";

// Only the cutover build and subsequent Cyprus releases can open in place.
const cutoverRevision = 31;
export function installedRevision(db: Database) {
  const rows = db.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
  const value = rows[0]?.revision;
  if (rows.length !== 1 || (value !== cutoverRevision && value !== 32 && value !== revision))
    throw new Error("Unsupported lifecycle installation");
  const required = ["operation_cutover","lifecycle_requests","lifecycle_job_handoffs","book_import_outputs",
    "lifecycle_choices","lifecycle_choice_parts","lifecycle_choice_recovery"];
  const tables = new Set(db.query<{name:string},[]>("SELECT name FROM sqlite_schema WHERE type='table'").all().map(row => row.name));
  if (!required.every(name => tables.has(name)) || tables.has("lifecycle_writer_destinations") !== (value !== cutoverRevision))
    throw new Error("Incomplete lifecycle installation");
  return value;
}

export function upgradeInstallation(db: Database) {
  if (installedRevision(db) === revision) return;
  db.transaction(() => {
    const prior = installedRevision(db);
    if (prior === revision) return;
    if (prior === cutoverRevision) {
      db.exec(destinationSchema);
      importDestinations(db);
    }
    // A located transfer used to be a top-level subscription. Preserve
    // its clock, attachment and wake sequence, including manual retries.
    db.exec(`UPDATE operations SET state_json=json_set(
      json_remove(state_json,'$.source','$.client','$.root','$.path','$.saved'),
      '$.v',2,'$.members',json_array(json_patch(
        json_object('source',state_json ->> '$.source','nativeId',substr(state_json ->> '$.source',9),
          'clientId',state_json ->> '$.client','location',json_object(
            'rootId',state_json ->> '$.root','relativePath',state_json ->> '$.path')),
        json_object('saved',state_json -> '$.saved'))))
      WHERE stage='observe-transfer' AND state_json ->> '$.v'=1
        AND state_json ->> '$.source' GLOB 'torrent:?*' AND json_type(state_json,'$.members') IS NULL`);
    db.run("UPDATE lifecycle_installation SET revision=? WHERE revision=?", [revision, prior]);
    if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
  }).immediate();
}
