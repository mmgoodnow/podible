import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./installation";

type Scope = { movieVersionId: number } | { tvVersionId: number } | { assetId: number } | { torrentId: number };

type Selection = "all" | "asset" | "movie" | "tv" | "torrent";

function affectedFiles(kind: "movie" | "tv") {
  return `SELECT file_id FROM ${kind}_version_files WHERE version_id=?1`;
}

// Attempts include abandoned and shared downloads. Only an exact source
// binding, a publication receipt, or recorded reuse proves file membership.
function insertProofs(scope: Selection) {
  const torrent = scope === "torrent";
  const video = scope === "movie" || scope === "tv";
  const asset = scope === "asset" ? "AND f.asset_id=?1" : "";

  // The suffix enables a primary-key lookup; only the exact source ID is proof.
  const bookProofs = `
    SELECT 'torrent:' || b.torrent_id,'asset:' || f.id
    FROM book_torrent_bindings b JOIN releases r ON r.id=b.release_id AND r.book_id=b.book_id
    JOIN media_torrents t ON t.id=b.torrent_id AND t.native_id=lower(r.info_hash)
    JOIN assets a ON a.source_release_id=r.id AND a.book_id=r.book_id
    JOIN asset_files f ON f.asset_id=a.id
      ${torrent ? "AND b.torrent_id=?1" : asset}
    UNION
    SELECT 'torrent:' || t.id,'asset:' || f.id FROM cross_seed_file_history h
    JOIN media_torrents t ON t.id=h.torrent_id
    JOIN asset_files f ON 'book-file:' || f.id=h.source_id
      AND f.id=substr(h.source_id,length('book-file:')+1)
      ${torrent ? "AND h.torrent_id=?1" : asset}`;

  function downloadScope(kind: "movie" | "tv") {
    if (!torrent) return video ? "AND f.file_id IN affected" : "";
    // Constrain both keys of the download view. Unary + removes column affinity
    // so SQLite can look up the prefixed attempt ID via its expression index.
    return `AND d.torrent_id=?1 AND d.acquisition_id IN (
      SELECT a.id FROM lifecycle_acquisition_transfers x
      JOIN ${kind}_acquisitions a ON '${kind}:' || a.id=+x.acquisition_id
      WHERE x.transfer_id='torrent:' || ?1
    )`;
  }
  const videoProofs = `
    SELECT 'torrent:' || t.id,'managed:' || f.file_id
    FROM movie_acquisition_downloads d
    JOIN movies v ON v.acquisition_id=d.acquisition_id
    JOIN movie_version_files f ON f.version_id=v.id
    JOIN media_torrents t ON t.id=d.torrent_id ${downloadScope("movie")}
    WHERE CASE WHEN v.pin IS NOT NULL THEN
      CASE WHEN json_valid(v.pin) THEN v.pin ->> '$.id'=t.id AND v.pin ->> '$.clientId'=t.client_id
        AND v.pin ->> '$.nativeId'=t.native_id AND v.pin ->> '$.offerKey'=t.offer_key END
    ELSE v.receipt ->> '$.versionId'=v.id AND v.receipt ->> '$.acquisitionId'=v.acquisition_id
      AND v.receipt ->> '$.downloadId'=t.id END
    UNION
    SELECT 'torrent:' || t.id,'managed:' || f.file_id
    FROM tv_acquisition_downloads d
    JOIN tv_versions v ON v.acquisition_id=d.acquisition_id
    JOIN tv_version_files f ON f.version_id=v.id
    JOIN media_torrents t ON t.id=d.torrent_id ${downloadScope("tv")}
    WHERE json_valid(v.facts_json) AND v.facts_json ->> '$.source.ref.clientId'=t.client_id
      AND v.facts_json ->> '$.source.ref.nativeId'=t.native_id
      AND coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key)=t.offer_key
      AND coalesce(v.facts_json ->> '$.source.manifest.infoHash',t.native_id)=t.native_id
    UNION
    SELECT 'torrent:' || t.id,'managed:' || f.id FROM cross_seed_file_history h
    JOIN media_torrents t ON t.id=h.torrent_id JOIN managed_content_files f ON f.id=h.source_id
      ${torrent ? "AND h.torrent_id=?1" : video ? "AND h.source_id IN affected" : ""}`;

  return `
    WITH movies AS (
      SELECT v.id,v.acquisition_id,p.value_json AS pin,
        CASE WHEN json_valid(a.decision_json) THEN a.decision_json -> '$.publication' END AS receipt
      FROM movie_versions v JOIN movie_acquisitions a ON a.id=v.acquisition_id
      LEFT JOIN app_state p ON p.key='release-health:movie-version-source:' || v.id
    )
    ${video ? `, affected AS (${affectedFiles(scope)})` : ""}
    INSERT INTO lifecycle_transfer_files(transfer_id,file_id)
    ${video ? videoProofs : scope === "asset" ? bookProofs : bookProofs + " UNION " + videoProofs}`;
}

export function importTransferFiles(db: Database): void {
  // Runtime refreshes also traverse these relations in reverse primary-key order.
  db.exec(`
    CREATE INDEX IF NOT EXISTS movie_files_by_file ON movie_version_files(file_id,version_id);
    CREATE INDEX IF NOT EXISTS tv_files_by_file ON tv_version_files(file_id,version_id);
    CREATE INDEX IF NOT EXISTS cross_seed_files_by_torrent ON cross_seed_file_history(torrent_id,source_id);
    ${insertProofs("all")};
  `);
}

// Re-prove the entire affected file or transfer, including evidence from
// other versions, other families and cross-seeds, in the writer's transaction.
export function refreshProofs(db: Database, scope: Scope): void {
  if (!usesLifecycle(db)) return;
  if (!db.inTransaction) throw new Error("Refreshing file proofs requires a transaction");

  if ("torrentId" in scope) {
    db.query("DELETE FROM lifecycle_transfer_files WHERE transfer_id='torrent:' || ?").run(scope.torrentId);
    db.query(insertProofs("torrent")).run(scope.torrentId);
  } else if ("assetId" in scope) {
    db.query(`DELETE FROM lifecycle_transfer_files WHERE file_id IN (
      SELECT 'asset:' || id FROM asset_files WHERE asset_id=?
    )`).run(scope.assetId);
    db.query(insertProofs("asset")).run(scope.assetId);
  } else {
    const kind = "movieVersionId" in scope ? "movie" : "tv";
    const id = "movieVersionId" in scope ? scope.movieVersionId : scope.tvVersionId;
    db.query(`DELETE FROM lifecycle_transfer_files WHERE file_id IN (
      SELECT 'managed:' || file_id FROM (${affectedFiles(kind)})
    )`).run(id);
    db.query(insertProofs(kind)).run(id);
  }
}
