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
const intactRegistration = `SELECT 1 FROM lifecycle_transfers t
  WHERE t.registration_id=?1 AND t.consumer_manifest=${consumerManifest}
    AND NOT EXISTS (SELECT 1 FROM lifecycle_transfer_custody WHERE transfer_id=t.id)`;

function controlEvidence(db: Database, kind: Video) {
  return `WITH consumers AS (
    SELECT k.id,k.target_id,a.finished_at FROM lifecycle_transfers t
    JOIN lifecycle_acquisition_transfers x ON x.transfer_id=t.id
    LEFT JOIN lifecycle_acquisitions a ON a.id=x.acquisition_id
    LEFT JOIN ${kind}_attempt_keys k ON '${kind}:' || k.id=a.id WHERE t.registration_id=?1
  ) ${intactRegistration}
    AND NOT EXISTS (SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id=t.id)`;
}

export function canInterruptDownload(db: Database, kind: Video, torrent: number, attempt: number) {
  return !!db.query(`${controlEvidence(db,kind)}
    AND EXISTS (SELECT 1 FROM consumers WHERE id=?2 AND finished_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM consumers WHERE id IS NULL OR (id<>?2 AND finished_at IS NULL))`
  ).get(torrent,attempt);
}

export function sharedVideoTransfers(kind: Video) {
  return `(SELECT k.id AS acquisition_id,t.registration_id AS torrent_id,k.target_id
    FROM lifecycle_acquisition_transfers x
    JOIN ${kind}_attempt_keys k ON '${kind}:' || k.id=x.acquisition_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.registration_id IS NOT NULL)`;
}

// Only the matching reuse attempt itself can be exempted from the consumer veto.
export function hasOtherOwner(db: Database, torrent: number, operation: string,
  reuse?: { acquisitionId:string; jobId:number; files:Set<string>; confirmed:boolean }) {
  const acquisition = reuse?.acquisitionId ?? null;
  return !db.query(`${intactRegistration}
    AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds h
      WHERE h.client_id IS NULL OR h.native_id IS NULL OR h.expected_transfer=t.id
        OR (h.client_id=t.client_id AND h.native_id=t.native_id))
    AND NOT EXISTS (SELECT 1 FROM lifecycle_version_origins v WHERE v.transfer_id=t.id)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_imports i WHERE i.transfer_id=t.id)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_contributions c WHERE c.transfer_id=t.id)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers x WHERE x.transfer_id=t.id AND x.acquisition_id IS NOT ?3)
    AND NOT EXISTS (SELECT 1 FROM lifecycle_seed_files s WHERE s.transfer_id=t.id
      AND (s.operation_id IS NOT ?2 OR s.acquisition_id IS NOT ?3 OR s.registration_no IS NOT ?1))
    AND (?3 IS NULL OR (
      EXISTS (SELECT 1 FROM lifecycle_acquisitions a JOIN lifecycle_source_pairs p ON p.acquisition_id=a.id
        JOIN jobs j ON j.acquisition_id=a.id
        WHERE a.id=?3 AND a.reason='reuse' AND a.status=CASE WHEN ?6 THEN 'finished' ELSE 'open' END AND p.transfer_id=t.id
          AND p.release_id=t.offer_key AND j.id=?4 AND j.type='torrent_reuse')
      AND json_array_length(?5)>0
      AND (SELECT count(*) FROM lifecycle_seed_files WHERE transfer_id=t.id)=json_array_length(?5)
      AND NOT EXISTS (SELECT value FROM json_each(?5) EXCEPT
        SELECT file_id FROM lifecycle_seed_files WHERE transfer_id=t.id AND (seeded_at IS NOT NULL)=?6)
    ))`).get(torrent,operation,acquisition,reuse?.jobId ?? null,JSON.stringify(reuse ? [...reuse.files] : []),Number(!!reuse?.confirmed));
}
