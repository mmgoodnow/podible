import type { Database } from "bun:sqlite";

// A slot reserves a place in an ordered choice. A destination is the
// immutable grant to one writer, including after that slot is reassigned.
// Neither is proof of an output: that still requires the file inventory.
export const contributionSchema = `CREATE TABLE lifecycle_contributions(
  id INTEGER PRIMARY KEY,
  part INTEGER NOT NULL DEFAULT 0 CHECK(part>=0),
  job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions ON DELETE CASCADE,
  version_id TEXT REFERENCES lifecycle_versions ON DELETE CASCADE,
  position INTEGER CHECK(position>=0),
  transfer_id TEXT REFERENCES lifecycle_transfers ON DELETE CASCADE,
  purpose TEXT NOT NULL CHECK(purpose IN ('allocate','report','selection','specific','repair','history')),
  requested_by INTEGER REFERENCES jobs(id) ON DELETE CASCADE,
  review_first INTEGER NOT NULL CHECK(review_first IN (0,1)),
  CHECK((version_id IS NULL)=(position IS NULL)),
  CHECK((version_id IS NULL)=(purpose IN ('allocate','report','history'))),
  CHECK((requested_by IS NOT NULL)=(purpose IN ('specific','repair'))),
  UNIQUE(job_id,part),
  CHECK(requested_by<job_id)
) STRICT;
CREATE INDEX lifecycle_destination_versions ON lifecycle_contributions(version_id,position);
CREATE TRIGGER retire_contribution BEFORE DELETE ON lifecycle_transfers BEGIN
  UPDATE lifecycle_contributions SET purpose='history',transfer_id=NULL,version_id=NULL,
    position=NULL,requested_by=NULL,review_first=0 WHERE transfer_id=OLD.id;
END;`;

export function migrateContributions(db:Database, producers:readonly number[]) {
  if (!db.inTransaction) throw Error("Contribution migration must be atomic");
  db.exec(`DROP INDEX lifecycle_destination_versions;
    ${contributionSchema}
    INSERT INTO lifecycle_contributions(job_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first)
      SELECT job_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first
      FROM lifecycle_writer_destinations;
    DROP TABLE lifecycle_writer_destinations;`);
  db.run(`INSERT INTO lifecycle_contributions(job_id,acquisition_id,purpose,review_first)
    SELECT j.id,j.acquisition_id,'history',0 FROM jobs j JOIN json_each(?) p ON p.value=j.id
    WHERE NOT EXISTS (SELECT 1 FROM lifecycle_contributions c WHERE c.job_id=j.id)`,[JSON.stringify(producers)]);
}

// Start from membership, not the proof: a missing proof must not make
// a transfer-backed job look like an independent local import.
export const writerSource = (source:'?2'|'d.acquisition_id') => `LEFT JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=${source}
  LEFT JOIN lifecycle_source_pairs p ON p.acquisition_id=x.acquisition_id
    AND p.transfer_id=x.transfer_id AND p.release_id=x.acquisition_id
  LEFT JOIN lifecycle_transfers t ON t.id=p.transfer_id`;

// A shared registration keeps its first offer. A later consumer may have
// selected a different offer for the same transfer; pin that exact alias.
export const contributionOffer = `coalesce((SELECT substr(alias.release_id,7)
  FROM lifecycle_source_pairs alias WHERE alias.acquisition_id=d.acquisition_id
    AND alias.transfer_id=d.transfer_id AND alias.release_id GLOB 'offer:*'),
  (SELECT offer_key FROM lifecycle_transfers WHERE id=d.transfer_id))`;

export function grantDestination(db:Database, grant:{
  writer:number; part:number; acquisition:string; item:string; version:string|null; native:string; position:number|null;
  purpose:"allocate"|"report"|"selection"|"specific"|"repair"; request:number|null; review:boolean;
}) {
  if (!db.inTransaction) throw new Error("Writer destination requires a transaction");
  return db.run(`INSERT INTO lifecycle_contributions
    (job_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first,part)
    SELECT j.id,?2,?4,?6,t.id,?7,?8,?9,?10 FROM jobs j
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=?2 AND i.item_id=?3
    ${writerSource("?2")} AND t.native_id=?5
    WHERE j.id=?1 AND x.transfer_id IS t.id
      AND (j.acquisition_id=?2 OR EXISTS (
        SELECT 1 FROM lifecycle_acquisition_items owner
        JOIN lifecycle_acquisitions a ON a.id=owner.acquisition_id
        WHERE owner.acquisition_id=j.acquisition_id AND owner.item_id=i.item_id
          AND owner.reserved=1 AND a.status='open' AND ?4 IS NOT NULL
          AND (NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=?4 OR id=?4)
            OR EXISTS (SELECT 1 FROM lifecycle_choices c JOIN lifecycle_choice_parts slot ON slot.choice_id=c.id
              WHERE c.version_id=?4 AND c.owner_job_id=j.id AND slot.position=?6 AND slot.writer_job_id IS NULL AND slot.release_id IS NULL))))
      AND (?4 IS NULL OR (t.id IS NOT NULL AND EXISTS (
        SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=?4 AND v.item_id=i.item_id)))`,
    [grant.writer,grant.acquisition,grant.item,grant.version,grant.native,grant.position,grant.purpose,
      grant.request,Number(grant.review),grant.part]).changes === 1;
}
