import { destinationSchema, sourcePairSchema } from "@podible/lifecycle/schema";
import type { Database } from "bun:sqlite";
import { revision, usesLifecycle } from "./installation";
import { importDestinations } from "./writer-destinations";

// Only the cutover build and subsequent Cyprus releases can open in place.
const cutoverRevision = 31;
export function installedRevision(db: Database, mode?: 'offline-copy') {
  const rows = db.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
  const value = rows[0]?.revision;
  if (rows.length !== 1 || (value !== cutoverRevision && value !== 32 && value !== 33 && value !== 34 && value !== revision))
    throw new Error("Unsupported lifecycle installation");
  const required = ["operation_cutover","lifecycle_requests","lifecycle_job_handoffs","book_import_outputs",
    "lifecycle_choices","lifecycle_choice_parts","lifecycle_choice_recovery"];
  const tables = new Set(db.query<{name:string},[]>("SELECT name FROM sqlite_schema WHERE type='table'").all().map(row => row.name));
  if (!required.every(name => tables.has(name)) || tables.has("lifecycle_writer_destinations") !== (value !== cutoverRevision)
      || tables.has("lifecycle_source_pairs") !== (value >= 34))
    throw new Error("Incomplete lifecycle installation");
  if (!mode && ["lifecycle_version_transfers","lifecycle_version_releases","lifecycle_file_sources"].some(table =>
      !db.query("SELECT 1 FROM pragma_table_info(?) WHERE name='part'").get(table)))
    throw new Error("Prepare a copy of this database before upgrading");
  return value;
}

// Only import exact associations: a registration's original offer, the
// book it was bound to, or a pinned version (including proven offer aliases).
// A list of releases and a list of transfers are not a matching.
export function importSourcePairs(db:Database) {
  if (!db.inTransaction) throw new Error("Source import requires a transaction");
  db.exec(`INSERT INTO lifecycle_source_pairs
    SELECT x.acquisition_id,x.transfer_id,r.release_id
    FROM lifecycle_acquisition_transfers x
    JOIN torrent_keys k USING(transfer_id)
    JOIN lifecycle_acquisition_releases r ON r.acquisition_id=x.acquisition_id
      AND r.release_id='offer:'||k.offer_key
    WHERE k.offer_key<>'' AND (x.acquisition_id GLOB 'movie:*' OR x.acquisition_id GLOB 'tv:*')
    UNION
    SELECT x.acquisition_id,x.transfer_id,x.acquisition_id
    FROM book_offers b JOIN lifecycle_acquisition_transfers x ON x.acquisition_id='book:'||b.id
    JOIN lifecycle_acquisition_releases r ON r.acquisition_id=x.acquisition_id AND r.release_id=x.acquisition_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.native_id=lower(b.info_hash)
    JOIN torrent_keys k USING(transfer_id)
    JOIN book_torrent_owners h ON h.torrent_id=k.id AND h.book_id=b.book_id
    UNION
    SELECT o.acquisition_id,o.transfer_id,r.release_id
    FROM lifecycle_version_transfers o JOIN lifecycle_version_releases r USING(version_id,acquisition_id)
    JOIN lifecycle_acquisitions a ON a.id=o.acquisition_id
    WHERE o.acquisition_id GLOB 'movie:*' OR o.acquisition_id GLOB 'tv:*' OR a.reason='item-part';

    -- The item worker formerly recorded a pair once per reserved item.
    -- Require every witness; a partial history cannot grant new ownership.
    WITH witnesses AS MATERIALIZED (
      SELECT item_id,reference,reference ->> '$[0]' AS acquisition_id,
        reference ->> '$[1]' AS transfer_id,reference ->> '$[2]' AS release_id
      FROM lifecycle_events WHERE event='source-pair' AND json_valid(reference)
    )
    INSERT INTO lifecycle_source_pairs
    SELECT DISTINCT w.acquisition_id,w.transfer_id,w.release_id FROM witnesses w
    JOIN lifecycle_acquisition_transfers USING(acquisition_id,transfer_id)
    JOIN lifecycle_acquisition_releases USING(acquisition_id,release_id)
    JOIN lifecycle_acquisition_items m USING(acquisition_id,item_id)
    WHERE m.reserved=1 AND w.reference=json_array(w.acquisition_id,w.transfer_id,w.release_id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items i
        WHERE i.acquisition_id=w.acquisition_id AND i.reserved=1 AND NOT EXISTS (
          SELECT 1 FROM witnesses e WHERE e.item_id=i.item_id AND e.reference=w.reference))
    ON CONFLICT DO NOTHING;`);
}

export function upgradeInstallation(db: Database) {
  if (installedRevision(db) === revision) return;
  db.transaction(() => {
    const prior = installedRevision(db);
    if (prior === revision) return;
    if (prior < 34) {
      db.exec(sourcePairSchema);
      importSourcePairs(db);
    }
    if (prior === cutoverRevision) {
      db.exec(destinationSchema);
      importDestinations(db);
    }
    // A located transfer used to be a top-level subscription. Preserve
    // its clock, attachment and wake sequence, including manual retries.
    if (prior < 33) db.exec(`UPDATE operations SET state_json=json_set(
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
