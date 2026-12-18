import type { Database } from "bun:sqlite";
import { consumerManifest } from "@podible/lifecycle/store";
type Video = "movie" | "tv";

// An owner outlives its catalog entry. A registration can have zero or more
// consumers; a consumer is an acquisition, not another torrent.
const bookCustody = `(SELECT CAST(substr(transfer_id,9) AS INTEGER) torrent_id,
  CAST(substr(work_id,6) AS INTEGER) book_id,created_at FROM lifecycle_transfer_custody
  WHERE work_id GLOB 'book:*' AND transfer_id GLOB 'torrent:*')`;
export const bookEdges = `(SELECT b.torrent_id,b.book_id,o.id AS release_id,b.created_at
  FROM ${bookCustody} b
  LEFT JOIN lifecycle_acquisition_transfers x
    ON x.transfer_id='torrent:' || b.torrent_id AND x.acquisition_id GLOB 'book:*'
  LEFT JOIN book_offers o ON 'book:' || o.id=x.acquisition_id)`;

// Collectors must count one registration even when it supplies several items.
// Stable ordering makes a consumer change invalidate the saved observation.
export function bookRegistrationSql() {
  // An unrecognized acquisition cannot be treated as an orphan. Require
  // the catalog owner and hash, not just a familiar acquisition ID prefix.
  return `(SELECT b.*, NOT EXISTS (
      SELECT 1 FROM lifecycle_acquisition_transfers a
      JOIN lifecycle_transfers t ON t.id=a.transfer_id
      WHERE a.transfer_id='torrent:' || b.torrent_id AND NOT EXISTS (
        SELECT 1 FROM book_offers o JOIN lifecycle_source_pairs p ON p.release_id='book:' || o.id
        WHERE o.book_id=b.book_id AND o.info_hash=t.native_id AND p.release_id=a.acquisition_id
          AND p.acquisition_id=a.acquisition_id AND p.transfer_id=a.transfer_id
      )
    ) AS consumers_complete, (SELECT json_group_array(o.id ORDER BY o.id)
    FROM lifecycle_acquisition_transfers x JOIN book_offers o ON 'book:' || o.id=x.acquisition_id
    WHERE x.transfer_id='torrent:' || b.torrent_id AND x.acquisition_id GLOB 'book:*') AS release_ids
    FROM ${bookCustody} b)`;
}

// Translate the two numeric catalog keys at the edge. A binding says
// which transfers an attempt tried, not which one supplied a version.
// Start with every consumer, not the subset visible in a catalog. An
// unrecognized edge must veto control even if the client tag still matches.
const intactConsumers = `EXISTS (SELECT 1 FROM lifecycle_transfers t
  WHERE t.registration_id=?1 AND t.consumer_manifest=${consumerManifest})`;

function controlEvidence(db: Database, kind: Video) {
  return `WITH consumers AS (
    SELECT k.id,k.target_id,a.finished_at FROM lifecycle_transfers t
    JOIN lifecycle_acquisition_transfers x ON x.transfer_id=t.id
    LEFT JOIN lifecycle_acquisitions a ON a.id=x.acquisition_id
    LEFT JOIN ${kind}_attempt_keys k ON '${kind}:' || k.id=a.id WHERE t.registration_id=?1
  ) SELECT 1 WHERE ${intactConsumers} AND NOT EXISTS (SELECT 1 FROM lifecycle_transfer_custody WHERE transfer_id='torrent:' || ?1)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_transfers t JOIN lifecycle_seed_files s ON s.transfer_id=t.id WHERE t.registration_id=?1)`;
}

export function canInterruptDownload(db: Database, kind: Video, torrent: number, attempt: number) {
  return !!db.query(`${controlEvidence(db,kind)}
    AND EXISTS (SELECT 1 FROM consumers WHERE id=?2 AND finished_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM consumers WHERE id IS NULL OR (id<>?2 AND finished_at IS NULL))`
  ).get(torrent,attempt);
}

export function sharedVideoTransfers(kind: Video) {
  return `(SELECT k.id AS acquisition_id,t.registration_id AS torrent_id,k.target_id
    FROM lifecycle_acquisition_transfers x
    JOIN ${kind}_attempt_keys k ON '${kind}:' || k.id=x.acquisition_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.registration_id IS NOT NULL)`;
}

// A standalone seed must never remove a primary registration. Include
// acquisitions without a video key and book owners retained after deletion.
export function hasOtherOwner(db: Database, torrent: number, operation: string) {
  return !!db.query(`SELECT 1 FROM lifecycle_transfer_custody WHERE transfer_id='torrent:' || ?1
    UNION ALL SELECT 1 WHERE NOT ${intactConsumers}
    UNION ALL SELECT 1 FROM lifecycle_origin_holds h JOIN lifecycle_transfers t ON t.id='torrent:' || ?1
      WHERE h.client_id IS NULL OR h.native_id IS NULL OR h.expected_transfer=t.id
        OR (h.client_id=t.client_id AND h.native_id=t.native_id)
    UNION ALL SELECT 1 FROM lifecycle_acquisition_transfers x JOIN lifecycle_transfers t ON t.id=x.transfer_id
    WHERE t.registration_id=?1
    UNION ALL SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id='torrent:' || ?1
      AND (s.operation_id IS NOT ?2 OR s.acquisition_id IS NOT NULL) LIMIT 1`).get(torrent,operation);
}

export function screenRegistrations(db: Database) {
  return `SELECT t.registration_id AS id FROM lifecycle_acquisition_transfers x JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.registration_id IS NOT NULL
    WHERE x.acquisition_id GLOB 'movie:*' OR x.acquisition_id GLOB 'tv:*'`;
}
