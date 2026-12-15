import { pendingPublications } from "../db/lifecycle/publications";
import { videoTransfers } from "../db/lifecycle/transfer-links";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { bookFilesUnder } from "./file-inventory";
import { usesLifecycle } from "../db/lifecycle/installation";
import type { Database, SQLQueryBindings } from "bun:sqlite";
import type { RetirementBinding } from "./torrent-retirement-types";

export type TorrentRetirementConsumers = { complete: boolean; count: number; jobIds: number[]; activePublications: number };

/** Exact, parameterized orphan/source queries. Unrelated table size never stands in for consumer evidence. */
export function readConsumerCount(db: Database, binding: RetirementBinding): TorrentRetirementConsumers {
  const get = (sql: string, ...params: SQLQueryBindings[]) => db.query(sql).get(...params) as Record<string, unknown> | null;
  const ids = (sql: string, ...params: SQLQueryBindings[]) => (db.query(sql).all(...params) as { job_id: number | null }[])
    .flatMap((row) => row.job_id === null ? [] : [row.job_id]);
  const number = (sql: string, ...params: SQLQueryBindings[]) => Number(get(sql, ...params)?.n ?? 0);
  try {
    let count = 0, jobIds: number[] = [], activePublications = 0;
    const converted = usesLifecycle(db);
    if (converted && get(`
      SELECT 1 FROM lifecycle_origin_holds
        WHERE client_id IS NULL OR native_id IS NULL OR (client_id=? AND native_id=?)
      UNION ALL
      SELECT 1 FROM lifecycle_transfers t JOIN lifecycle_seed_files s ON s.transfer_id=t.id
        WHERE t.client_id=? AND t.native_id=?
      LIMIT 1`, binding.clientId,binding.hash,binding.clientId,binding.hash))
      return { complete: false, count, jobIds, activePublications };
    count += bookFilesUnder(db, binding.directory);
    if (binding.media === "books") {
      if (converted && get(`SELECT 1 FROM lifecycle_transfers t JOIN lifecycle_acquisition_transfers a
        ON a.transfer_id=t.id WHERE t.client_id=? AND t.native_id=? AND a.acquisition_id NOT GLOB 'book:*' LIMIT 1`,
        binding.clientId,binding.hash)) return { complete: false, count, jobIds, activePublications };
      const common = !!get("SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name='book_torrent_bindings'");
      const row = get(common ? `SELECT b.book_id,b.release_id FROM book_torrent_bindings b
        JOIN media_torrents t ON t.id=b.torrent_id WHERE t.client_id=? AND t.native_id=?`
        : "SELECT book_id,release_id FROM book_torrents WHERE client_id=? AND info_hash=?", binding.clientId, binding.hash);
      if (!row) return { complete: false, count, jobIds, activePublications };
      count += number("SELECT EXISTS(SELECT 1 FROM books WHERE id=?) AS n", Number(row.book_id));
      count += Number(row.release_id !== null);
      count += number("SELECT COUNT(*) AS n FROM releases WHERE info_hash=?", binding.hash);
      count += number(`SELECT COUNT(*) AS n FROM assets WHERE book_id=? OR source_release_id IN
        (SELECT id FROM releases WHERE info_hash=?)`, Number(row.book_id), binding.hash);
      jobIds = ids(`SELECT id AS job_id FROM jobs WHERE book_id=? OR release_id IN
        (SELECT id FROM releases WHERE info_hash=?) ORDER BY id LIMIT 101`, Number(row.book_id), binding.hash);
    } else {
      const row = get("SELECT id, location_json FROM media_torrents WHERE client_id=? AND native_id=?", binding.clientId, binding.hash);
      if (!row) return { complete: false, count, jobIds, activePublications };
      const id = Number(row.id);
      if (binding.packHistory) {
        const { candidateVersionId, packVersionId } = binding.packHistory;
        if (converted && get(`SELECT 1 FROM lifecycle_version_files f
          JOIN lifecycle_seed_files x ON x.file_id=f.file_id WHERE f.version_id=? LIMIT 1`, "tv:" + candidateVersionId))
          return { complete: false, count, jobIds, activePublications };
        const relative = JSON.parse(String(row.location_json)).relativePath;
        const conflict = get(`SELECT 1 FROM book_torrent_bindings WHERE torrent_id=?
          UNION ALL SELECT 1 FROM releases WHERE info_hash=?
          UNION ALL SELECT 1 FROM tv_active_episodes a JOIN tv_version_file_episodes f
            ON f.version_id=a.version_id AND f.episode_id=a.episode_id WHERE f.file_id IN
              (SELECT file_id FROM tv_version_files WHERE version_id=?)
          UNION ALL SELECT 1 FROM ${pendingPublications(db,"tv")} p JOIN tv_version_files f ON f.version_id=p.version_id WHERE f.file_id IN
              (SELECT file_id FROM tv_version_files WHERE version_id=?)
          UNION ALL SELECT 1 FROM movie_version_files f WHERE f.file_id IN
              (SELECT file_id FROM tv_version_files WHERE version_id=?)
          UNION ALL SELECT 1 FROM media_content_losses WHERE file_id IN
              (SELECT file_id FROM tv_version_files WHERE version_id IN (?,?))
          UNION ALL SELECT 1 FROM media_torrents t JOIN media_torrents owned ON owned.id=?
            WHERE t.id<>owned.id AND CASE WHEN json_valid(t.location_json) THEN
              json_extract(t.location_json,'$.rootId') IN ('tv','movies') AND (
                json_extract(t.location_json,'$.relativePath')=? OR
                instr(json_extract(t.location_json,'$.relativePath'), ? || '/')=1 OR
                instr(?,json_extract(t.location_json,'$.relativePath') || '/')=1) END
          LIMIT 1`, id, binding.hash, candidateVersionId, candidateVersionId, candidateVersionId, candidateVersionId, packVersionId, id, relative, relative, relative);
        if (conflict) return { complete: false, count, jobIds, activePublications };
      }
      if (converted) {
        count += number("SELECT count(*) AS n FROM lifecycle_acquisition_transfers WHERE transfer_id=?", "torrent:" + id);
        count += number("SELECT count(*) AS n FROM lifecycle_version_transfers WHERE transfer_id=?", "torrent:" + id);
        // A second policy may stage the same version, even when the original
        // acquisition was never bound to that policy's catalog key.
        activePublications = number(`WITH bindings AS (
          SELECT acquisition_id FROM lifecycle_acquisition_transfers WHERE transfer_id=?1
        )
        SELECT count(*) AS n FROM lifecycle_publication_intents p WHERE
          p.version_id IN (SELECT version_id FROM lifecycle_version_transfers WHERE transfer_id=?1)
          OR p.version_id IN (SELECT id FROM lifecycle_versions WHERE acquisition_id IN bindings)
          OR p.version_id IN (SELECT version_id FROM lifecycle_version_files JOIN lifecycle_transfer_files USING(file_id)
            WHERE transfer_id=?1)
          OR p.scope IN (SELECT 'movie:' || target_id FROM movie_attempt_keys WHERE 'movie:' || id IN bindings
            UNION SELECT 'tv:' || target_id FROM tv_attempt_keys WHERE 'tv:' || id IN bindings)`, "torrent:" + id);
      }
      for (const media of ["movie", "tv"] as const) {
        jobIds.push(...ids(`SELECT a.job_id FROM ${videoHistory(db,media).attempts} a JOIN ${videoTransfers(db,media)} d ON d.acquisition_id=a.id
          WHERE d.torrent_id=? ORDER BY a.id LIMIT 101`, id));
        if (converted) continue;
        activePublications += number(`SELECT COUNT(*) AS n FROM ${media}_publications p
          JOIN ${media}_versions v ON v.id=p.version_id WHERE EXISTS (
            SELECT 1 FROM ${media}_acquisitions a JOIN ${media}_acquisition_downloads d ON d.acquisition_id=a.id
            WHERE d.torrent_id=? AND (a.target_id=p.target_id OR a.id=v.acquisition_id))`, id);
        count += number(`SELECT COUNT(*) AS n FROM ${media}_acquisition_downloads WHERE torrent_id=?`, id);
        // Before conversion the only evidence of an unbound version is the import receipt.
        count += number(`SELECT COUNT(*) AS n FROM ${media}_versions WHERE json_valid(facts_json)
          AND json_extract(facts_json,'$.source.ref.clientId')=? AND json_extract(facts_json,'$.source.ref.nativeId')=?`, binding.clientId, binding.hash);
        if (number(`SELECT EXISTS(SELECT 1 FROM ${media}_versions WHERE NOT json_valid(facts_json)) AS n`))
          return { complete: false, count, jobIds: [], activePublications };
      }
    }
    const unique = [...new Set(jobIds)];
    return { complete: unique.length <= 100 && jobIds.length <= 200, count, jobIds: unique.slice(0, 100), activePublications };
  } catch {
    // Missing schemas, malformed metadata and unknown projections are blockers, never empty proofs.
    return { complete: false, count: 0, jobIds: [], activePublications: 0 };
  }
}
