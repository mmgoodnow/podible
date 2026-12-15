import { pendingPublications } from "../db/lifecycle/publications";
import { bookRegistrations, videoTransfers } from "../db/lifecycle/transfer-links";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { videoVersionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { bookFilesUnder } from "./file-inventory";
import { usesLifecycle } from "../db/lifecycle/installation";
import { executionJoin, liveExecution } from "../db/execution-link";
import { retainedHistory, type WithdrawalHistory } from "@podible/lifecycle/retirement";
import { provenConsumers } from "@podible/lifecycle/store";
import type { Database, SQLQueryBindings } from "bun:sqlite";
import type { RetirementBinding } from "./torrent-retirement-types";

export type TorrentRetirementConsumers = { complete: boolean; count: number; jobIds: number[]; activePublications: number;
  history?: NonNullable<ReturnType<typeof retainedHistory>> };

/** Exact, parameterized orphan/source queries. Unrelated table size never stands in for consumer evidence. */
export function readConsumerCount(db: Database, binding: RetirementBinding, withdrawal?: WithdrawalHistory): TorrentRetirementConsumers {
  const get = (sql: string, ...params: SQLQueryBindings[]) => db.query(sql).get(...params) as Record<string, unknown> | null;
  const ids = (sql: string, ...params: SQLQueryBindings[]) => (db.query(sql).all(...params) as { job_id: number | null }[])
    .flatMap((row) => row.job_id === null ? [] : [row.job_id]);
  const number = (sql: string, ...params: SQLQueryBindings[]) => Number(get(sql, ...params)?.n ?? 0);
  try {
    let count = 0, jobIds: number[] = [], activePublications = 0;
    let history: TorrentRetirementConsumers["history"];
    const converted = usesLifecycle(db);
    if (converted && !provenConsumers(db,binding.clientId,binding.hash))
      return { complete:false, count, jobIds, activePublications };
    if (withdrawal && (!withdrawal.withdrawn || binding.packHistory || binding.media === "books"))
      return { complete:false, count, jobIds, activePublications };
    const records = converted ? `(SELECT k.id,k.location_json,t.client_id,t.native_id
      FROM torrent_keys k JOIN lifecycle_transfers t ON k.transfer_id=t.id)` : "media_torrents";
    const offers = converted ? "book_offers" : "releases";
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
      const row = get(`SELECT b.book_id,json_array_length(b.release_ids) AS consumers FROM ${bookRegistrations(db)} b
        JOIN ${records} t ON t.id=b.torrent_id WHERE b.consumers_complete AND t.client_id=? AND t.native_id=?`, binding.clientId, binding.hash);
      if (!row) return { complete: false, count, jobIds, activePublications };
      count += number("SELECT EXISTS(SELECT 1 FROM books WHERE id=?) AS n", Number(row.book_id));
      count += Number(row.consumers);
      count += number(`SELECT COUNT(*) AS n FROM ${offers} WHERE info_hash=?`, binding.hash);
      count += number(`SELECT COUNT(*) AS n FROM assets WHERE book_id=? OR source_release_id IN
        (SELECT id FROM ${offers} WHERE info_hash=?)`, Number(row.book_id), binding.hash);
      jobIds = ids(`SELECT id AS job_id FROM jobs WHERE book_id=? OR release_id IN
        (SELECT id FROM ${offers} WHERE info_hash=?) ORDER BY id LIMIT 101`, Number(row.book_id), binding.hash);
    } else {
      const row = get(`SELECT id, location_json FROM ${records} WHERE client_id=? AND native_id=?`, binding.clientId, binding.hash);
      if (!row) return { complete: false, count, jobIds, activePublications };
      const id = Number(row.id);
      if (binding.packHistory) {
        const { candidateVersionId, candidateAcquisitionId, packVersionId } = binding.packHistory;
        if (converted) {
          history = retainedHistory(db,"torrent:" + id,{
            acquisitionId:"tv:" + candidateAcquisitionId, versionId:"tv:" + candidateVersionId,
          }) ?? undefined;
          if (!history) return { complete:false, count, jobIds, activePublications };
        }
        const relative = JSON.parse(String(row.location_json)).relativePath;
        const fileConflict = converted
          ? get(`SELECT 1 FROM media_content_losses l JOIN lifecycle_version_files f ON f.file_id='managed:' || l.file_id
            WHERE f.version_id IN (?,?) LIMIT 1`,"tv:" + candidateVersionId,"tv:" + packVersionId)
          : get(`SELECT 1 FROM tv_active_episodes a JOIN tv_version_file_episodes f
            ON f.version_id=a.version_id AND f.episode_id=a.episode_id WHERE f.file_id IN
              (SELECT file_id FROM tv_version_files WHERE version_id=?1)
            UNION ALL SELECT 1 FROM ${pendingPublications(db,"tv")} p JOIN tv_version_files f ON f.version_id=p.version_id
              WHERE f.file_id IN (SELECT file_id FROM tv_version_files WHERE version_id=?1)
            UNION ALL SELECT 1 FROM movie_version_files WHERE file_id IN (SELECT file_id FROM tv_version_files WHERE version_id=?1)
            UNION ALL SELECT 1 FROM media_content_losses WHERE file_id IN (SELECT file_id FROM tv_version_files WHERE version_id IN (?1,?2))
            LIMIT 1`,candidateVersionId,packVersionId);
        const conflict = fileConflict || get(`SELECT 1 FROM ${bookRegistrations(db)} WHERE torrent_id=?
          UNION ALL SELECT 1 FROM ${offers} WHERE info_hash=?
          UNION ALL SELECT 1 FROM ${records} t JOIN ${records} owned ON owned.id=?
            WHERE t.id<>owned.id AND CASE WHEN json_valid(t.location_json) THEN
              json_extract(t.location_json,'$.rootId') IN ('tv','movies') AND (
                json_extract(t.location_json,'$.relativePath')=? OR
                instr(json_extract(t.location_json,'$.relativePath'), ? || '/')=1 OR
                instr(?,json_extract(t.location_json,'$.relativePath') || '/')=1) END
          LIMIT 1`, id, binding.hash, id, relative, relative, relative);
        if (conflict) return { complete: false, count, jobIds, activePublications };
      }
      if (converted) {
        if (withdrawal) {
          history = retainedHistory(db,"torrent:" + id,withdrawal) ?? undefined;
          if (!history) return { complete:false, count, jobIds, activePublications };
        }
        if (!history) {
          count += number("SELECT count(*) AS n FROM lifecycle_acquisition_transfers WHERE transfer_id=?", "torrent:" + id);
          count += number("SELECT count(*) AS n FROM lifecycle_version_transfers WHERE transfer_id=?", "torrent:" + id);
        }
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
        jobIds = ids(`SELECT j.id AS job_id FROM lifecycle_acquisition_transfers x
          JOIN jobs j USING(acquisition_id) ${executionJoin}
          WHERE x.transfer_id=? AND (${liveExecution(db)}) IS NOT 0 LIMIT 101`,"torrent:" + id);
      } else for (const media of ["movie", "tv"] as const) {
        const versions = videoVersionKeys(db,media);
        const links = videoVersionHistory(db,media);
        jobIds.push(...ids(`SELECT a.job_id FROM ${videoHistory(db,media).attempts} a JOIN ${videoTransfers(db,media)} d ON d.acquisition_id=a.id
          WHERE d.torrent_id=? ORDER BY a.id LIMIT 101`, id));
        activePublications += number(`SELECT COUNT(*) AS n FROM ${media}_publications p
          JOIN ${links} h ON h.version_id=p.version_id WHERE EXISTS (
            SELECT 1 FROM ${media}_acquisitions a JOIN ${media}_acquisition_downloads d ON d.acquisition_id=a.id
            WHERE d.torrent_id=? AND (a.target_id=p.target_id OR a.id=h.acquisition_id))`, id);
        const displaced = binding.packHistory;
        const approved = JSON.stringify(displaced ? ["tv:" + displaced.candidateAcquisitionId] : withdrawal?.acquisitionIds ?? []);
        count += number(`SELECT COUNT(*) AS n FROM ${media}_acquisition_downloads WHERE torrent_id=?
          AND '${media}:' || acquisition_id NOT IN (SELECT value FROM json_each(?))`, id, approved);
        // Before conversion the only evidence of an unbound version is the import receipt.
        count += number(`SELECT COUNT(*) AS n FROM ${versions} v LEFT JOIN ${links} h ON v.id=h.version_id
          WHERE json_valid(v.facts_json)
          AND json_extract(v.facts_json,'$.source.ref.clientId')=? AND json_extract(v.facts_json,'$.source.ref.nativeId')=?
          AND (h.acquisition_id IS NULL OR '${media}:' || h.acquisition_id NOT IN (SELECT value FROM json_each(?))
            OR (? IS NOT NULL AND v.id<>?))`, binding.clientId, binding.hash, approved,
          displaced?.candidateVersionId ?? null, displaced?.candidateVersionId ?? null);
        if (number(`SELECT EXISTS(SELECT 1 FROM ${versions} WHERE NOT json_valid(facts_json)) AS n`))
          return { complete: false, count, jobIds: [], activePublications };
      }
    }
    const unique = [...new Set(jobIds)];
    return { complete: unique.length <= 100 && jobIds.length <= 200, count, jobIds: unique.slice(0, 100), activePublications, history };
  } catch {
    // Missing schemas, malformed metadata and unknown projections are blockers, never empty proofs.
    return { complete: false, count: 0, jobIds: [], activePublications: 0 };
  }
}
