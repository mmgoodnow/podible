import { typedGet, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { consumerManifest } from "@podible/lifecycle/store";
type Video = "movie" | "tv";

// An owner outlives its catalog entry. A registration can have zero or more
// consumers; a consumer is an acquisition, not another torrent.
const bookCustody = `(SELECT t.registration_id AS torrent_id,c.transfer_id,t.native_id,
  CAST(substr(c.work_id,6) AS INTEGER) book_id,c.created_at FROM lifecycle_transfer_custody c
  JOIN lifecycle_transfers t ON t.id=c.transfer_id
  WHERE c.work_id GLOB 'book:*' AND t.registration_id IS NOT NULL)`;
// Keep an unmatched row for every unknown consumer, including one with
// only an offer alias. An acquisition's other transfers are not evidence.
const bookConsumers = `(SELECT x.transfer_id,o.id AS release_id,o.book_id,o.info_hash
  FROM lifecycle_acquisition_transfers x
  LEFT JOIN lifecycle_source_pairs p ON p.acquisition_id=x.acquisition_id
    AND p.transfer_id=x.transfer_id AND p.release_id NOT GLOB 'offer:*'
  LEFT JOIN lifecycle_release_sources s ON s.release_id=p.release_id AND s.acquisition_id=p.acquisition_id
  LEFT JOIN book_offers o ON 'book:' || o.id=s.release_id)`;
export const bookEdges = `(SELECT b.torrent_id,b.book_id,c.release_id,b.created_at
  FROM ${bookCustody} b LEFT JOIN ${bookConsumers} c ON c.transfer_id=b.transfer_id
    AND c.book_id=b.book_id AND c.info_hash=b.native_id)`;

// Collectors must count one registration even when it supplies several items.
// Stable ordering makes a consumer change invalidate the saved observation.
export function bookRegistrationSql() {
  // An unrecognized acquisition cannot be treated as an orphan. Require
  // the catalog owner and hash, not just a familiar acquisition ID prefix.
  return `(SELECT b.torrent_id,b.book_id,b.created_at, NOT EXISTS (
      SELECT 1 FROM ${bookConsumers} c WHERE c.transfer_id=b.transfer_id
        AND (c.release_id IS NULL OR c.book_id IS NOT b.book_id OR c.info_hash IS NOT b.native_id)
    ) AS consumers_complete, (SELECT json_group_array(c.release_id ORDER BY c.release_id)
    FROM ${bookConsumers} c WHERE c.transfer_id=b.transfer_id AND c.release_id IS NOT NULL) AS release_ids
    FROM ${bookCustody} b)`;
}

// Translate the two numeric catalog keys at the edge. A binding says
// which transfers an attempt tried, not which one supplied a version.
// Start with every consumer, not the subset visible in a catalog. An
// unrecognized edge must veto control even if the client tag still matches.
const intactRegistration = (torrent: number) => sql`SELECT 1 FROM lifecycle_transfers t
  WHERE t.registration_id=${torrent} AND t.consumer_manifest=${sql.raw(consumerManifest)}
    AND NOT EXISTS (SELECT 1 FROM lifecycle_transfer_custody WHERE transfer_id=t.id)`;

function controlEvidence(kind: Video, torrent: number) {
  return sql`WITH consumers AS (
    SELECT k.id,k.target_id,a.finished_at FROM lifecycle_transfers t
    JOIN lifecycle_acquisition_transfers x ON x.transfer_id=t.id
    LEFT JOIN lifecycle_acquisitions a ON a.id=x.acquisition_id
    LEFT JOIN ${sql.table(kind + "_attempt_keys")} k ON ${kind + ":"} || k.id=a.id WHERE t.registration_id=${torrent}
  ) ${intactRegistration(torrent)}
    AND NOT EXISTS (SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id=t.id)`;
}

export function canInterruptDownload(db: Database, kind: Video, torrent: number, attempt: number) {
  return !!typedGet(db, sql`${controlEvidence(kind, torrent)}
    AND EXISTS (SELECT 1 FROM consumers WHERE id=${attempt} AND finished_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM consumers WHERE id IS NULL OR (id<>${attempt} AND finished_at IS NULL))`);
}

export function sharedVideoTransfers(kind: Video) {
  return `(SELECT k.id AS acquisition_id,t.registration_id AS torrent_id,k.target_id
    FROM lifecycle_acquisition_transfers x
    JOIN ${kind}_attempt_keys k ON '${kind}:' || k.id=x.acquisition_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.registration_id IS NOT NULL)`;
}

// Only the matching reuse attempt itself can be exempted from the consumer veto.
export function hasOtherOwner(db: Database, torrent: number, operation: string,
  reuse?: { jobId?:number; files:Set<string>; confirmed:boolean }) {
  const files = JSON.stringify(reuse ? [...reuse.files] : []);
  return !typedGet(db, sql`${intactRegistration(torrent)}
    AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds h
      WHERE h.client_id IS NULL OR h.native_id IS NULL OR h.expected_transfer=t.id
        OR (h.client_id=t.client_id AND h.native_id=t.native_id))
    AND NOT EXISTS (SELECT 1 FROM lifecycle_version_origins v WHERE v.transfer_id=t.id)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_imports i WHERE i.transfer_id=t.id)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_contributions c WHERE c.transfer_id=t.id)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers x WHERE x.transfer_id=t.id)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id=t.id
      AND (s.operation_id IS NOT ${operation} OR s.acquisition_id IS NOT NULL OR s.registration_no IS NOT ${torrent}))
    AND (${Number(!!reuse)}=0 OR (
      (EXISTS (SELECT 1 FROM operation_receipts j JOIN lifecycle_reuse_operations o ON o.job_id=j.id
        WHERE o.operation_id=${operation} AND j.id=${reuse?.jobId ?? null} AND j.type='torrent_reuse' AND j.acquisition_id IS NULL)
        OR EXISTS (SELECT 1 FROM lifecycle_reuse_operations o JOIN operations a ON a.id='reuse:' || o.operation_id
          WHERE o.operation_id=${operation} AND o.job_id IS NULL AND a.kind='reuse'
            AND a.input_json->>'$.operationId'=o.operation_id))
      AND json_array_length(${files})>0
      AND (SELECT count(*) FROM lifecycle_seed_files WHERE transfer_id=t.id)=json_array_length(${files})
      AND NOT EXISTS (SELECT value FROM json_each(${files}) EXCEPT
        SELECT file_id FROM lifecycle_seed_files WHERE transfer_id=t.id AND (seeded_at IS NOT NULL)=${Number(!!reuse?.confirmed)})
    ))`);
}
