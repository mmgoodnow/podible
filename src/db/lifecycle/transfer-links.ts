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
