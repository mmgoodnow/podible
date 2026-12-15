import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./installation";

type Video = "movie" | "tv";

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
