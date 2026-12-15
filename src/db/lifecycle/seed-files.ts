import type { Database } from "bun:sqlite";
import { installSeedFiles, installTransferFiles } from "@podible/lifecycle/schema";

export function installSeedConsumers(db: Database) {
  // The normal source download is audited separately for independent seed
  // bytes. Any other registration may rely on the library file itself.
  db.exec(`
    CREATE VIEW lifecycle_seed_consumers AS
    SELECT DISTINCT k.id AS file_id, x.transfer_id
    FROM managed_content_file_keys k JOIN lifecycle_seed_files x ON x.file_id=k.inventory_id;
  `);
}

// The legacy key has a reserved prefix for numeric asset IDs. Compare
// namespaced strings, never CAST: book-file:09 must not authorize asset:9.
export function importSeedFiles(db: Database) {
  if (!db.inTransaction) throw new Error("Seed conversion requires a transaction");
  // The previous worker erased feed rows as soon as a mismatch was
  // detected, before asking the client to stop. Also protect registrations
  // still waiting for their first observation. Neither earns a feed ordinal.
  db.exec(`WITH active AS MATERIALIZED (
    SELECT value_json AS body FROM app_state
    WHERE key GLOB 'cross-seed:optimistic:*' AND CASE WHEN json_valid(value_json) THEN
      value_json ->> '$.status' IN ('monitoring','removing')
      AND key='cross-seed:optimistic:' || (value_json ->> '$.operationId')
      AND value_json ->> '$.plan.id'=value_json ->> '$.planId'
      AND value_json ->> '$.plan.candidate.identity.v1'=value_json ->> '$.ref.nativeId'
      AND json_type(value_json,'$.torrentId')='integer' END
  ), evidence(source_id,torrent_id,operation_id,seeded_at) AS (
    SELECT source_id,torrent_id,operation_id,seeded_at FROM cross_seed_file_history
    UNION ALL
    SELECT DISTINCT member.value ->> '$.source.id',body ->> '$.torrentId',body ->> '$.operationId',NULL
    FROM active JOIN lifecycle_transfers t ON t.id='torrent:' || (body ->> '$.torrentId')
      AND t.client_id=body ->> '$.ref.clientId' AND t.native_id=body ->> '$.ref.nativeId'
    CROSS JOIN json_each(body,'$.plan.files') member
    WHERE member.type='object' AND member.value ->> '$.role'='content' AND json_type(member.value,'$.source.id')='text'
      AND NOT EXISTS (SELECT 1 FROM cross_seed_file_history h
        WHERE h.source_id=member.value ->> '$.source.id' AND h.torrent_id=body ->> '$.torrentId')
  ), claims AS (
    SELECT *,CASE WHEN source_id GLOB 'book-file:*' THEN 'asset:' || substr(source_id,11)
      ELSE 'managed:' || source_id END AS inventory_id FROM evidence
  )
  INSERT INTO lifecycle_seed_files(transfer_id,file_id,operation_id,seeded_at,source_key,registration_no,pending_file)
    SELECT t.id,f.id,c.operation_id,c.seeded_at,c.source_id,c.torrent_id,
      CASE WHEN t.id IS NOT NULL AND f.id IS NULL AND c.inventory_id GLOB 'managed:?*' THEN c.inventory_id END
    FROM claims c LEFT JOIN lifecycle_transfers t ON t.id='torrent:' || c.torrent_id
    LEFT JOIN lifecycle_files f ON t.id IS NOT NULL AND f.id=c.inventory_id`);
  const old = "SELECT source_id,torrent_id,operation_id,seeded_at FROM cross_seed_file_history";
  const current = "SELECT source_key,registration_no,operation_id,seeded_at FROM lifecycle_seed_files WHERE seeded_at IS NOT NULL";
  if (db.query(old + " EXCEPT " + current + " LIMIT 1").get() ||
      db.query(current + " EXCEPT " + old + " LIMIT 1").get())
    throw new Error("Seed history conversion mismatch");
}

// Only for an already converted installation. Preserve independent reuse
// acquisitions and conservative ownerless links even without feed history.
export function upgradeSeedFiles(db: Database) {
  if (!db.inTransaction) throw new Error("Seed upgrade requires a transaction");
  if (db.query("SELECT 1 FROM pragma_table_info('lifecycle_seed_files') WHERE name='operation_id'").get()) return;
  db.exec(`CREATE TEMP TABLE prior_seed_links AS SELECT transfer_id,file_id,acquisition_id FROM lifecycle_seed_files;
    DROP VIEW lifecycle_seed_consumers;
    DROP VIEW lifecycle_transfer_files;
    DROP TABLE lifecycle_seed_files;`);
  installSeedFiles(db);
  importSeedFiles(db);
  db.exec(`INSERT INTO lifecycle_seed_files(transfer_id,file_id,acquisition_id)
    SELECT transfer_id,file_id,acquisition_id FROM prior_seed_links WHERE 1
    ON CONFLICT(transfer_id,file_id) WHERE acquisition_id IS NULL DO NOTHING`);
  if (db.query(`SELECT * FROM prior_seed_links EXCEPT
    SELECT transfer_id,file_id,acquisition_id FROM lifecycle_seed_files LIMIT 1`).get())
    throw new Error("Seed membership conversion mismatch");
  installTransferFiles(db);
  installSeedConsumers(db);
  db.exec("DROP TABLE temp.prior_seed_links; DROP TABLE cross_seed_file_history");
}
