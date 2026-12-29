import { registrationSweep } from "../db/lifecycle/registration-sweep";
import { liveAcquisitionWriter } from "./acquisition-writers";
import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import { bookRegistrationSql } from "../db/lifecycle/transfer-links";
import { bookFilesUnder } from "./file-inventory";
import { maintenanceCandidate, retainedHistory, type WithdrawalHistory } from "@podible/lifecycle/retirement";
import type { Database } from "bun:sqlite";
import type { RetirementBinding } from "./torrent-retirement-types";

export type TorrentRetirementConsumers = { complete: boolean; released?:boolean; count: number; jobIds: number[]; activePublications: number;
  revision?: string; history?: NonNullable<ReturnType<typeof retainedHistory>> };

/** Exact, parameterized orphan/source queries. Unrelated table size never stands in for consumer evidence. */
export function readConsumerCount(db: Database, binding: RetirementBinding, withdrawal?: WithdrawalHistory, claim = false): TorrentRetirementConsumers {
  try {
    let count = 0, jobIds: number[] = [], activePublications = 0;
    let custody: string | undefined;
    let history: TorrentRetirementConsumers["history"];
    const candidate = maintenanceCandidate(db,{clientId:binding.clientId,infoHash:binding.hash});
    if (!candidate)
      return { complete:false, count, jobIds, activePublications };
    if (withdrawal && (!withdrawal.withdrawn || binding.displaced || binding.media === "books"))
      return { complete:false, count, jobIds, activePublications };
    count += bookFilesUnder(db, binding.directory);
    if (binding.media === "books") {
      const row = typedGet(db, sql<{ book_id: number }>`SELECT b.book_id FROM ${sql.raw(bookRegistrationSql())} b
        JOIN lifecycle_transfers t ON t.registration_id=b.torrent_id WHERE b.consumers_complete AND t.client_id=${binding.clientId} AND t.native_id=${binding.hash}`);
      if (!row) return { complete: false, count, jobIds, activePublications };
      const bookId = Number(row.book_id);
      custody = "book:" + bookId;
      const offers = dbSql.selectFrom("book_offers").where("info_hash", "=", binding.hash);
      count += typedGet(db, dbSql.selectFrom("books").select("id").where("id", "=", bookId)) ? 1 : 0;
      count += typedGet(db, offers.select(eb => eb.fn.countAll<number>().as("n")))!.n;
      count += typedGet(db, dbSql.selectFrom("assets").select(eb => eb.fn.countAll<number>().as("n"))
        .where(eb => eb.or([eb("book_id", "=", bookId), eb("source_release_id", "in", offers.select("id"))])))!.n;
      jobIds = typedAll(db, dbSql.selectFrom("operations").select("receipt as id")
        .where(eb => eb.or([eb("book_id", "=", bookId), eb("release_id", "in", offers.select("id"))]))
        .orderBy("id").limit(101)).map(row => row.id);
    } else {
      const row = typedGet(db, dbSql.selectFrom("lifecycle_transfers").select(["registration_id as id", "location_json"])
        .where("registration_id", "is not", null).where("client_id", "=", binding.clientId).where("native_id", "=", binding.hash));
      if (!row) return { complete: false, count, jobIds, activePublications };
      const id = Number(row.id);
      if (binding.displaced) {
        const { versionId, acquisitionId, replacement, withdrawnWork } = binding.displaced;
        history = retainedHistory(db,candidate.id,{acquisitionId, versionId, withdrawnWork}) ?? undefined;
        if (!history) return { complete:false, count, jobIds, activePublications };
        const relative = JSON.parse(String(row.location_json)).relativePath;
        const fileConflict = typedGet(db, sql`SELECT 1 FROM media_content_losses l JOIN lifecycle_version_files f ON f.file_id='managed:' || l.file_id
            WHERE f.version_id IN (${versionId},${replacement ?? versionId}) LIMIT 1`);
        const conflict = fileConflict || typedGet(db, sql`SELECT 1 FROM ${sql.raw(bookRegistrationSql())} WHERE torrent_id=${id}
          UNION ALL SELECT 1 FROM book_offers WHERE info_hash=${binding.hash}
          UNION ALL SELECT 1 FROM lifecycle_transfers t
            WHERE t.registration_id<>${id} AND CASE WHEN json_valid(t.location_json) THEN
              json_extract(t.location_json,'$.rootId') IN ('tv','movies') AND (
                json_extract(t.location_json,'$.relativePath')=${relative} OR
                instr(json_extract(t.location_json,'$.relativePath'), ${relative} || '/')=1 OR
                instr(${relative},json_extract(t.location_json,'$.relativePath') || '/')=1) END
          LIMIT 1`);
        if (conflict) return { complete: false, count, jobIds, activePublications };
      }
      if (withdrawal) {
        history = retainedHistory(db,candidate.id,withdrawal) ?? undefined;
        if (!history) return { complete:false, count, jobIds, activePublications };
      }
    }
    const writers = typedAll(db, sql<{ receipt: number }>`SELECT DISTINCT j.receipt FROM lifecycle_acquisition_transfers x
      JOIN operations j ON ${liveAcquisitionWriter(sql`x.acquisition_id`)}
      WHERE x.transfer_id=${candidate.id} LIMIT 101`);
    jobIds.push(...writers.map(row => row.receipt));
    if (!history) count += candidate.attempts + candidate.origins;
    // A second policy may stage the same version, even when the original
    // acquisition was never bound to that policy's catalog key.
    activePublications = typedGet(db, sql<{ n: number }>`WITH bindings AS (
      SELECT acquisition_id FROM lifecycle_acquisition_transfers WHERE transfer_id=${candidate.id}
    )
    SELECT count(*) AS n FROM lifecycle_publication_intents p WHERE
      p.version_id IN (SELECT version_id FROM lifecycle_version_origins WHERE transfer_id=${candidate.id})
      OR p.version_id IN (SELECT id FROM lifecycle_versions WHERE acquisition_id IN bindings)
      OR p.version_id IN (SELECT version_id FROM lifecycle_version_files JOIN lifecycle_transfer_files USING(file_id)
        WHERE transfer_id=${candidate.id})
      OR p.scope IN (SELECT 'movie:' || target_id FROM movie_attempt_keys WHERE 'movie:' || id IN bindings
        UNION SELECT 'tv:' || target_id FROM tv_attempt_keys WHERE 'tv:' || id IN bindings)`)!.n;
    const unique = [...new Set(jobIds)];
    const { revision, complete, released } = registrationSweep(db, candidate.id, claim, custody);
    return { complete: complete && unique.length <= 100 && jobIds.length <= 200,
      revision, released, count, jobIds: unique.slice(0, 100), activePublications, history };
  } catch {
    // Missing schemas, malformed metadata and unknown projections are blockers, never empty proofs.
    return { complete: false, count: 0, jobIds: [], activePublications: 0 };
  }
}
