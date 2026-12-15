import type { Database } from "bun:sqlite";
import { consumerManifest, transferClaims } from "@podible/lifecycle/store";
import type { TorrentRecord } from "../../media/torrent-records-schema";
import { requestReads } from "./request-reads";
import { usesLifecycle } from "./installation";
import { torrentSql } from "./transfers";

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
export function bookRegistrationSql(shared: boolean) {
  if (!shared) return `(SELECT torrent_id,book_id,created_at,1 AS consumers_complete,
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
  return videoTransferSource(usesLifecycle(db))(kind);
}

// Start with every consumer, not the subset visible in a catalog. An
// unrecognized edge must veto control even if the client tag still matches.
const intactConsumers = `EXISTS (SELECT 1 FROM lifecycle_transfers t JOIN torrent_keys k ON k.transfer_id=t.id
  WHERE k.id=?1 AND t.consumer_manifest=${consumerManifest})`;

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
  ) SELECT 1 WHERE ${intactConsumers} AND NOT EXISTS (SELECT 1 FROM book_torrent_owners WHERE torrent_id=?1)
    AND NOT EXISTS (SELECT 1 FROM torrent_keys t JOIN lifecycle_seed_files s USING(transfer_id) WHERE t.id=?1)`;
}

export function canInterruptDownload(db: Database, kind: Video, torrent: number, attempt: number) {
  return !!db.query(`${controlEvidence(db,kind)}
    AND EXISTS (SELECT 1 FROM consumers WHERE id=?2 AND finished_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM consumers WHERE id IS NULL OR (id<>?2 AND finished_at IS NULL))`
  ).get(torrent,attempt);
}

export function withdrawalCandidates(db: Database, kind: Video, client: string) {
  const requests = requestReads(db);
  const { records } = torrentSql(requests.shared);
  const downloads = videoTransferSource(requests.shared)(kind);
  return db.query<TorrentRecord,[string]>(`SELECT * FROM ${records} WHERE client_id=? AND id IN (
    SELECT d.torrent_id FROM ${downloads} d JOIN ${requests[kind]} r ON r.target_id=d.target_id
    WHERE r.withdrawn_at IS NOT NULL) ORDER BY id`).all(client);
}

// Check all item claims, including those without a catalog request key.
export const endedTransferClaims = `NOT EXISTS (
  SELECT 1 FROM torrent_keys t JOIN (${transferClaims}) d USING(transfer_id)
  WHERE t.id=?1 AND (d.withdrawn_at IS NULL OR d.proven IS NOT 1))`;

export function canPauseWithdrawnBook(db: Database, torrent: number, book: number) {
  if (!usesLifecycle(db)) return !!db.query(`SELECT 1 FROM book_torrent_bindings b
    WHERE b.torrent_id=?1 AND b.book_id=?2 AND b.release_id IS NOT NULL
      AND EXISTS (SELECT 1 FROM book_requests WHERE book_id=?2)
      AND NOT EXISTS (SELECT 1 FROM book_requests WHERE book_id=?2 AND withdrawn_at IS NULL)
      AND NOT EXISTS (SELECT 1 FROM movie_acquisition_downloads WHERE torrent_id=?1)
      AND NOT EXISTS (SELECT 1 FROM tv_acquisition_downloads WHERE torrent_id=?1)
      AND NOT EXISTS (SELECT 1 FROM cross_seed_file_history WHERE torrent_id=?1)`).get(torrent,book);
  // The lifecycle checks authorization. The catalog proves identity only.
  return !!db.query(`SELECT 1 FROM book_torrent_owners b JOIN torrent_keys t ON t.id=b.torrent_id
    WHERE b.torrent_id=?1 AND b.book_id=?2 AND ${intactConsumers} AND ${endedTransferClaims}
      AND NOT EXISTS (SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id=t.transfer_id)
      AND NOT EXISTS (SELECT 1 FROM book_request_keys k LEFT JOIN lifecycle_requests r ON r.id='book:' || k.id
        WHERE k.book_id=?2 AND r.withdrawn_at IS NULL)
      AND NOT EXISTS (
        SELECT 1 FROM lifecycle_acquisition_transfers x WHERE x.transfer_id=t.transfer_id AND NOT EXISTS (
          SELECT 1 FROM book_offers o JOIN lifecycle_acquisition_items m ON m.acquisition_id='book:' || o.id
          WHERE m.acquisition_id=x.acquisition_id AND o.book_id=b.book_id
            AND m.item_id=o.media_type || ':' || o.book_id AND m.reserved=1)
      )`).get(torrent,book);
}

export function canPauseWithdrawnVideo(db: Database, kind: Video, torrent: number) {
  const proof = `${controlEvidence(db, kind)} AND EXISTS (SELECT 1 FROM consumers)`;
  if (!usesLifecycle(db)) return !!db.query(`${proof}
    AND NOT EXISTS (SELECT 1 FROM consumers c LEFT JOIN ${kind}_requests r ON r.target_id=c.target_id
      WHERE c.id IS NULL OR r.withdrawn_at IS NULL)`).get(torrent);
  // Independently verify catalog membership. A broken request link must
  // not masquerade as the last withdrawal. Unrelated seasons can stay open.
  const member = kind === "movie" ? "d.item_id='movie:' || c.target_id"
    : "EXISTS (SELECT 1 FROM lifecycle_tv_items i WHERE i.item_id=d.item_id AND i.target_id=c.target_id)";
  return !!db.query(`${proof} AND ${endedTransferClaims}
    AND NOT EXISTS (SELECT 1 FROM consumers c WHERE c.id IS NULL OR NOT EXISTS (
      SELECT 1 FROM lifecycle_acquisition_items d WHERE d.acquisition_id='${kind}:' || c.id AND d.reserved=1 AND ${member}))
    AND NOT EXISTS (SELECT 1 FROM consumers c JOIN ${kind}_request_keys k ON k.target_id=c.target_id
      WHERE NOT EXISTS (SELECT 1 FROM lifecycle_demands d
        WHERE d.id='${kind}:' || k.id AND d.user_id=k.user_id AND ${member}))`).get(torrent);
}

export function videoTransferSource(shared: boolean) {
  if (!shared) return (kind: Video) => `(SELECT d.acquisition_id,d.torrent_id,k.target_id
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
export function hasOtherOwner(db: Database, torrent: number, operation: string) {
  if (!usesLifecycle(db)) return !!db.query(`SELECT 1 FROM book_torrent_bindings WHERE torrent_id=?1
    UNION ALL SELECT 1 FROM movie_acquisition_downloads WHERE torrent_id=?1
    UNION ALL SELECT 1 FROM tv_acquisition_downloads WHERE torrent_id=?1
    UNION ALL SELECT 1 FROM cross_seed_file_history WHERE torrent_id=?1 AND operation_id IS NOT ?2 LIMIT 1`).get(torrent,operation);
  return !!db.query(`SELECT 1 FROM book_torrent_owners WHERE torrent_id=?1
    UNION ALL SELECT 1 WHERE NOT ${intactConsumers}
    UNION ALL SELECT 1 FROM lifecycle_origin_holds h JOIN lifecycle_transfers t ON t.id='torrent:' || ?1
      WHERE h.client_id IS NULL OR h.native_id IS NULL OR h.expected_transfer=t.id
        OR (h.client_id=t.client_id AND h.native_id=t.native_id)
    UNION ALL SELECT 1 FROM lifecycle_acquisition_transfers x JOIN torrent_keys t USING(transfer_id)
    WHERE t.id=?1
    UNION ALL SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id='torrent:' || ?1
      AND (s.operation_id IS NOT ?2 OR s.acquisition_id IS NOT NULL) LIMIT 1`).get(torrent,operation);
}

export function screenRegistrations(db: Database) {
  if (!usesLifecycle(db)) return "SELECT torrent_id FROM movie_acquisition_downloads UNION SELECT torrent_id FROM tv_acquisition_downloads";
  return `SELECT t.id FROM lifecycle_acquisition_transfers x JOIN torrent_keys t USING(transfer_id)
    WHERE x.acquisition_id GLOB 'movie:*' OR x.acquisition_id GLOB 'tv:*'`;
}
