import { bookRegistrationSql } from "../db/lifecycle/transfer-links";
import { torrentSql } from "../db/lifecycle/transfers";
import { bookFilesUnder } from "./file-inventory";
import { executionJoin, liveExecution } from "../db/execution-link";
import { maintenanceCandidate, retainedHistory, type WithdrawalHistory } from "@podible/lifecycle/retirement";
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
    const candidate = maintenanceCandidate(db,{clientId:binding.clientId,infoHash:binding.hash});
    if (!candidate)
      return { complete:false, count, jobIds, activePublications };
    if (withdrawal && (!withdrawal.withdrawn || binding.packHistory || binding.media === "books"))
      return { complete:false, count, jobIds, activePublications };
    const { records } = torrentSql();
    count += bookFilesUnder(db, binding.directory);
    if (binding.media === "books") {
      const row = get(`SELECT b.book_id,json_array_length(b.release_ids) AS consumers FROM ${bookRegistrationSql()} b
        JOIN ${records} t ON t.id=b.torrent_id WHERE b.consumers_complete AND t.client_id=? AND t.native_id=?`, binding.clientId, binding.hash);
      if (!row) return { complete: false, count, jobIds, activePublications };
      count += number("SELECT EXISTS(SELECT 1 FROM books WHERE id=?) AS n", Number(row.book_id));
      count += Number(row.consumers);
      count += number(`SELECT COUNT(*) AS n FROM book_offers WHERE info_hash=?`, binding.hash);
      count += number(`SELECT COUNT(*) AS n FROM assets WHERE book_id=? OR source_release_id IN
        (SELECT id FROM book_offers WHERE info_hash=?)`, Number(row.book_id), binding.hash);
      jobIds = ids(`SELECT id AS job_id FROM jobs WHERE book_id=? OR release_id IN
        (SELECT id FROM book_offers WHERE info_hash=?) ORDER BY id LIMIT 101`, Number(row.book_id), binding.hash);
    } else {
      const row = get(`SELECT id, location_json FROM ${records} WHERE client_id=? AND native_id=?`, binding.clientId, binding.hash);
      if (!row) return { complete: false, count, jobIds, activePublications };
      const id = Number(row.id);
      if (binding.packHistory) {
        const { candidateVersionId, candidateAcquisitionId, packVersionId } = binding.packHistory;
        history = retainedHistory(db,candidate.id,{
          acquisitionId:"tv:" + candidateAcquisitionId, versionId:"tv:" + candidateVersionId,
        }) ?? undefined;
        if (!history) return { complete:false, count, jobIds, activePublications };
        const relative = JSON.parse(String(row.location_json)).relativePath;
        const fileConflict = get(`SELECT 1 FROM media_content_losses l JOIN lifecycle_version_files f ON f.file_id='managed:' || l.file_id
            WHERE f.version_id IN (?,?) LIMIT 1`,"tv:" + candidateVersionId,"tv:" + packVersionId);
        const conflict = fileConflict || get(`SELECT 1 FROM ${bookRegistrationSql()} WHERE torrent_id=?
          UNION ALL SELECT 1 FROM book_offers WHERE info_hash=?
          UNION ALL SELECT 1 FROM ${records} t JOIN ${records} owned ON owned.id=?
            WHERE t.id<>owned.id AND CASE WHEN json_valid(t.location_json) THEN
              json_extract(t.location_json,'$.rootId') IN ('tv','movies') AND (
                json_extract(t.location_json,'$.relativePath')=? OR
                instr(json_extract(t.location_json,'$.relativePath'), ? || '/')=1 OR
                instr(?,json_extract(t.location_json,'$.relativePath') || '/')=1) END
          LIMIT 1`, id, binding.hash, id, relative, relative, relative);
        if (conflict) return { complete: false, count, jobIds, activePublications };
      }
      if (withdrawal) {
        history = retainedHistory(db,candidate.id,withdrawal) ?? undefined;
        if (!history) return { complete:false, count, jobIds, activePublications };
      }
      if (!history) count += candidate.attempts + candidate.origins;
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
          UNION SELECT 'tv:' || target_id FROM tv_attempt_keys WHERE 'tv:' || id IN bindings)`, candidate.id);
      jobIds = ids(`SELECT j.id AS job_id FROM lifecycle_acquisition_transfers x
        JOIN jobs j USING(acquisition_id) ${executionJoin}
        WHERE x.transfer_id=? AND (${liveExecution(db)}) IS NOT 0 LIMIT 101`,candidate.id);
    }
    const unique = [...new Set(jobIds)];
    return { complete: unique.length <= 100 && jobIds.length <= 200, count, jobIds: unique.slice(0, 100), activePublications, history };
  } catch {
    // Missing schemas, malformed metadata and unknown projections are blockers, never empty proofs.
    return { complete: false, count: 0, jobIds: [], activePublications: 0 };
  }
}
