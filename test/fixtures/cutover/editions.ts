import { bookOutputJoin } from "../../../src/db/lifecycle/book-outputs";
import type { Database } from "bun:sqlite";

import { PENDING_EDITION_SCORE } from "../../../src/library/asset-selection";
import { BookVersions } from "../../../src/db/lifecycle/book-versions";
import type { ManifestationRow } from "../../../src/app-types";

/** After importVersions, before the application installation marker exists. */
export function migrateBookVersions(db: Database) {
  if (!db.inTransaction) throw new Error("Book version migration requires a transaction");
  // Older databases appended selection_note and language during upgrades.
  const columns = db.query<{ name: string }, []>("PRAGMA table_info(manifestations)").all()
    .map(({ name }) => name === "created_at" ? "v.created_at" : `k."${name.replaceAll('"', '""')}"`).join(",");
  // Preserve numeric keys, their AUTOINCREMENT high water mark and incoming FKs.
  // The key is allocated before its version, in the same transaction.
  db.exec(`
    ALTER TABLE manifestations RENAME TO manifestation_keys;
    ALTER TABLE manifestation_keys DROP COLUMN created_at;
    ALTER TABLE manifestation_keys ADD COLUMN version_id TEXT AS ('book:' || id)
      REFERENCES lifecycle_versions(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED;
    CREATE UNIQUE INDEX manifestation_version ON manifestation_keys(version_id);
  `);
  const versions = new BookVersions(db);
  for (const item of db.query<Pick<ManifestationRow, "book_id" | "kind">, []>("SELECT DISTINCT book_id,kind FROM manifestation_keys").all())
    versions.publish(item);
  return `(SELECT ${columns} FROM manifestation_keys k JOIN lifecycle_versions v ON v.id=k.version_id)`;
}

// Older writers used the alternate score for both complete editions and
// upgrades awaiting verification. Only reclassify an exact, staged intent.
export function hidePendingEditions(db:Database) {
  if (!db.inTransaction) throw new Error("Pending edition upgrade requires a transaction");
  db.run(`UPDATE manifestation_keys AS m SET preferred_score=?
    WHERE preferred_score=-1 AND NOT EXISTS (
      SELECT 1 FROM lifecycle_publications p WHERE p.version_id=m.version_id AND p.status='active'
    ) AND EXISTS (
      SELECT 1 FROM app_state WHERE key IN ('book-quality-upgrade:' || m.id,'book-quality-repair:' || m.id)
        AND CASE WHEN json_valid(value_json) THEN
          value_json ->> '$.status'='staged' AND value_json ->> '$.candidateId'=m.id
          AND value_json ->> '$.bookId'=m.book_id AND value_json ->> '$.media'=m.kind
          AND json_type(value_json,'$.parts')='integer' AND value_json ->> '$.parts'>0
        END
    )`,[PENDING_EDITION_SCORE]);

  // Older same-release repairs had no source pin. A current client ID
  // alone cannot establish which client was inspected. Require an earlier
  // observation or an owned download marker, or a wholly unmanaged source.
  db.run(`UPDATE app_state AS plan SET value_json=json_set(plan.value_json,'$.reported',
      json_object('releaseId',b.id,'nativeId',b.info_hash,'clientId',t.client_id))
    FROM manifestation_keys m
    JOIN jobs j ON m.acquisition_key='book-repair:' || j.id AND j.book_id=m.book_id AND j.type='import'
    JOIN book_offers b ON b.id=j.release_id AND b.book_id=m.book_id AND b.media_type=m.kind
      AND j.acquisition_id='book:' || b.id
    LEFT JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=j.acquisition_id
    LEFT JOIN lifecycle_transfers t ON t.id=x.transfer_id
    LEFT JOIN torrent_keys k ON k.transfer_id=t.id
    LEFT JOIN app_state marker ON marker.key='canonical-book-download:' || t.client_id || ':' || t.native_id
    WHERE plan.key='book-quality-repair:' || m.id AND m.preferred_score=?
      AND CASE WHEN json_valid(plan.value_json) AND json_valid(j.payload_json) THEN
        json_type(plan.value_json,'$.reported') IS NULL AND plan.value_json ->> '$.status'='staged'
        AND plan.value_json ->> '$.reviewJobId'=j.id AND plan.value_json ->> '$.candidateId'=m.id
        AND plan.value_json ->> '$.parts'=1 AND json_type(j.payload_json,'$.userReportedIssue')='true' END
      AND CASE WHEN x.transfer_id IS NULL THEN
        NOT EXISTS (SELECT 1 FROM lifecycle_transfers WHERE native_id=b.info_hash)
      ELSE t.native_id=b.info_hash AND t.client_id<>'' AND (
        CASE WHEN json_valid(k.observation_json) THEN k.observation_json ->> '$.ref.clientId'=t.client_id
          AND k.observation_json ->> '$.ref.nativeId'=t.native_id END
        OR CASE WHEN json_valid(marker.value_json) THEN marker.value_json ->> '$.rootToken'=k.root_token END
      ) END`,[PENDING_EDITION_SCORE]);
}

export function importBookOutputs(db: Database) {
  db.exec(`INSERT INTO book_import_outputs(job_id,asset_id)
    SELECT j.id,a.id ${bookOutputJoin} AND a.import_key='import:' || j.id`);
}
