import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./installation";

type Video = "movie" | "tv";

// An owner outlives its catalog entry. A registration can have zero or more
// consumers; a consumer is an acquisition, not another torrent.
export const bookEdges = `(SELECT b.torrent_id,b.book_id,o.id AS release_id,b.created_at
  FROM book_torrent_owners b
  LEFT JOIN lifecycle_acquisition_transfers x
    ON x.transfer_id='torrent:' || b.torrent_id AND x.acquisition_id GLOB 'book:*'
  LEFT JOIN book_offers o ON 'book:' || o.id=x.acquisition_id)`;

export function bookConsumers(db: Database) {
  return usesLifecycle(db) ? bookEdges : "book_torrent_bindings";
}

// Collectors must count one registration even when it supplies several items.
// Stable ordering makes a consumer change invalidate the saved observation.
export function bookRegistrations(db: Database) {
  if (!usesLifecycle(db)) return `(SELECT torrent_id,book_id,created_at,1 AS consumers_complete,
    CASE WHEN release_id IS NULL THEN '[]' ELSE json_array(release_id) END AS release_ids
    FROM book_torrent_bindings)`;
  // An unrecognized acquisition cannot be treated as an orphan. Require
  // the catalog owner and hash, not just a familiar acquisition ID prefix.
  return `(SELECT b.*, NOT EXISTS (
      SELECT 1 FROM lifecycle_acquisition_transfers a
      JOIN lifecycle_transfers t ON t.id=a.transfer_id
      WHERE a.transfer_id='torrent:' || b.torrent_id AND NOT EXISTS (
        SELECT 1 FROM book_offers o WHERE o.book_id=b.book_id AND o.info_hash=t.native_id
          AND 'book:' || o.id=a.acquisition_id
      )
    ) AS consumers_complete, (SELECT json_group_array(o.id ORDER BY o.id)
    FROM lifecycle_acquisition_transfers x JOIN book_offers o ON 'book:' || o.id=x.acquisition_id
    WHERE x.transfer_id='torrent:' || b.torrent_id AND x.acquisition_id GLOB 'book:*') AS release_ids
    FROM book_torrent_owners b)`;
}

// Translate the two numeric catalog keys at the edge. A binding says
// which transfers an attempt tried, not which one supplied a version.
export function videoTransfers(db: Database, kind: Video) {
  return videoTransferSource(db)(kind);
}

// Start with every consumer, not the subset visible in a catalog. An
// unrecognized edge must veto control even if the client tag still matches.
function controlEvidence(db: Database, kind: Video) {
  if (!usesLifecycle(db)) {
    const other = kind === "movie" ? "tv" : "movie";
    return `WITH consumers AS (
      SELECT a.id,a.target_id,a.finished_at FROM ${kind}_acquisition_downloads d
      LEFT JOIN ${kind}_acquisitions a ON a.id=d.acquisition_id WHERE d.torrent_id=?1
    ) SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM ${other}_acquisition_downloads WHERE torrent_id=?1)
      AND NOT EXISTS (SELECT 1 FROM book_torrent_bindings WHERE torrent_id=?1)
      AND NOT EXISTS (SELECT 1 FROM cross_seed_file_history WHERE torrent_id=?1)`;
  }
  return `WITH consumers AS (
    SELECT k.id,k.target_id,a.finished_at FROM torrent_keys t
    JOIN lifecycle_acquisition_transfers x USING(transfer_id)
    LEFT JOIN lifecycle_acquisitions a ON a.id=x.acquisition_id
    LEFT JOIN ${kind}_attempt_keys k ON '${kind}:' || k.id=a.id WHERE t.id=?1
  ) SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM book_torrent_owners WHERE torrent_id=?1)
    AND NOT EXISTS (SELECT 1 FROM torrent_keys t JOIN lifecycle_seed_files s USING(transfer_id) WHERE t.id=?1)`;
}

export function canInterruptDownload(db: Database, kind: Video, torrent: number, attempt: number) {
  return !!db.query(`${controlEvidence(db,kind)}
    AND EXISTS (SELECT 1 FROM consumers WHERE id=?2 AND finished_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM consumers WHERE id IS NULL OR (id<>?2 AND finished_at IS NULL))`
  ).get(torrent,attempt);
}

export function canPauseWithdrawnMovie(db: Database, torrent: number) {
  // A missing demand link is not a withdrawal. Require ended requests for
  // every owner, including any claim without a numeric catalog request key.
  const proof = `${controlEvidence(db, "movie")} AND EXISTS (SELECT 1 FROM consumers)`;
  if (!usesLifecycle(db)) return !!db.query(`${proof}
    AND NOT EXISTS (SELECT 1 FROM consumers c LEFT JOIN movie_requests r ON r.target_id=c.target_id
      WHERE c.id IS NULL OR r.withdrawn_at IS NULL)`).get(torrent);
  return !!db.query(`${proof}
    AND NOT EXISTS (SELECT 1 FROM consumers c
      LEFT JOIN lifecycle_demands d ON d.item_id='movie:' || c.target_id
      WHERE c.id IS NULL OR d.withdrawn_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM consumers c JOIN movie_request_keys k ON k.target_id=c.target_id
      LEFT JOIN lifecycle_demands d ON d.id='movie:' || k.id AND d.item_id='movie:' || c.target_id AND d.user_id=k.user_id
      WHERE d.withdrawn_at IS NULL)`).get(torrent);
}

export function videoTransferSource(db: Database) {
  if (!usesLifecycle(db)) return (kind: Video) => `(SELECT d.acquisition_id,d.torrent_id,k.target_id
    FROM ${kind}_acquisition_downloads d JOIN ${kind}_acquisitions k ON k.id=d.acquisition_id)`;
  return sharedVideoTransfers;
}

export function sharedVideoTransfers(kind: Video) {
  return `(SELECT k.id AS acquisition_id,t.id AS torrent_id,k.target_id
    FROM lifecycle_acquisition_transfers x
    JOIN ${kind}_attempt_keys k ON '${kind}:' || k.id=x.acquisition_id
    JOIN torrent_keys t ON t.transfer_id=x.transfer_id)`;
}

// A standalone seed must never remove a primary registration. Include
// acquisitions without a video key and book owners retained after deletion.
export function hasPrimaryOwner(db: Database, torrent: number) {
  if (!usesLifecycle(db)) return !!db.query(`SELECT 1 FROM book_torrent_bindings WHERE torrent_id=?1
    UNION ALL SELECT 1 FROM movie_acquisition_downloads WHERE torrent_id=?1
    UNION ALL SELECT 1 FROM tv_acquisition_downloads WHERE torrent_id=?1 LIMIT 1`).get(torrent);
  return !!db.query(`SELECT 1 FROM book_torrent_owners WHERE torrent_id=?1
    UNION ALL SELECT 1 FROM lifecycle_acquisition_transfers x JOIN torrent_keys t USING(transfer_id)
    WHERE t.id=?1 LIMIT 1`).get(torrent);
}

export function screenRegistrations(db: Database) {
  if (!usesLifecycle(db)) return "SELECT torrent_id FROM movie_acquisition_downloads UNION SELECT torrent_id FROM tv_acquisition_downloads";
  return `SELECT t.id FROM lifecycle_acquisition_transfers x JOIN torrent_keys t USING(transfer_id)
    WHERE x.acquisition_id GLOB 'movie:*' OR x.acquisition_id GLOB 'tv:*'`;
}
