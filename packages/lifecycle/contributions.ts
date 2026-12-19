import type { Database } from "bun:sqlite";
import { fingerprint, RankingStore } from "./rankings";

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
  release_id TEXT NOT NULL REFERENCES lifecycle_release_sources(release_id),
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

// A release is an input of an acquisition, not another attempt. The part
// number belongs to its original acquisition, even when a new writer reuses it.
export const sourceSchema = `
CREATE TABLE lifecycle_release_sources(
  release_id TEXT PRIMARY KEY, acquisition_id TEXT NOT NULL,
  part INTEGER NOT NULL CHECK(part>=0),
  reason TEXT NOT NULL, phase TEXT NOT NULL, error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
  authority TEXT NOT NULL DEFAULT 'unknown' CHECK(authority IN ('unknown','request','independent','both')),
  UNIQUE(acquisition_id,part),
  FOREIGN KEY(acquisition_id,release_id) REFERENCES lifecycle_acquisition_releases ON DELETE CASCADE
) STRICT;
`;
export const sourceGuards = `
CREATE INDEX lifecycle_source_writers ON lifecycle_contributions(release_id,job_id);
CREATE TRIGGER require_contribution_source BEFORE INSERT ON lifecycle_contributions
WHEN NOT EXISTS (SELECT 1 FROM lifecycle_release_sources WHERE release_id=NEW.release_id AND acquisition_id=NEW.acquisition_id)
BEGIN SELECT RAISE(ABORT,'Unknown contribution source'); END;`;

export function migrateReleaseSources(db:Database) {
  if (!db.inTransaction) throw Error("Source migration requires a transaction");
  if (db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_release_sources'").get()) return;
  db.exec(sourceSchema);
  db.exec(`INSERT INTO lifecycle_release_sources
    SELECT x.release_id,a.id,0,a.reason,CASE WHEN a.status='cancelled' THEN 'cancelled' ELSE a.phase END,
      a.error,a.created_at,a.updated_at,a.authority
    FROM lifecycle_acquisition_releases x JOIN lifecycle_acquisitions a ON a.id=x.acquisition_id
    WHERE x.release_id=a.id;
    `);
  if (db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_contributions'").get()) {
    db.exec(`ALTER TABLE lifecycle_contributions ADD COLUMN release_id TEXT REFERENCES lifecycle_release_sources(release_id);
      UPDATE lifecycle_contributions SET release_id=acquisition_id;` + sourceGuards);
  }
}

export function sourceOrigin(db:Database, release:string) {
  const row = db.query<{acquisition_id:string;part:number;authority:string},[string]>(
    "SELECT acquisition_id,part,authority FROM lifecycle_release_sources WHERE release_id=?").get(release);
  if (!row) throw Error("Missing release origin");
  return row;
}

export function migrateContributions(db:Database, producers:readonly number[]) {
  if (!db.inTransaction) throw Error("Contribution migration must be atomic");
  db.exec(`DROP INDEX lifecycle_destination_versions;
    ${contributionSchema + sourceGuards}
    INSERT INTO lifecycle_contributions(job_id,acquisition_id,release_id,version_id,position,transfer_id,purpose,requested_by,review_first)
      SELECT job_id,acquisition_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first
      FROM lifecycle_writer_destinations;
    DROP TABLE lifecycle_writer_destinations;`);
  db.run(`INSERT INTO lifecycle_contributions(job_id,acquisition_id,release_id,purpose,review_first)
    SELECT j.id,j.acquisition_id,j.acquisition_id,'history',0 FROM jobs j JOIN json_each(?) p ON p.value=j.id
    WHERE NOT EXISTS (SELECT 1 FROM lifecycle_contributions c WHERE c.job_id=j.id)`,[JSON.stringify(producers)]);
}

export class SourceStore {
  constructor(private db:Database) {}

  add(owner:string, release:string, reason:string, phase:string, at:string) {
    if (!this.db.inTransaction) throw Error("Expected source transaction");
    this.db.run(`INSERT INTO lifecycle_release_sources(release_id,acquisition_id,part,reason,phase,created_at,updated_at)
      SELECT ?1,?2,coalesce(max(part)+1,0),?3,?4,?5,?5 FROM lifecycle_release_sources WHERE acquisition_id=?2`,
      [release,owner,reason,phase,at]);
  }

  progress(release:string,phase:string,error:string|null,at:string) {
    if (!this.db.inTransaction) throw Error("Expected source transaction");
    const row = this.db.query<{id:string},[string,string|null,string,string,string]>(`
      UPDATE lifecycle_release_sources SET phase=?,error=?,updated_at=?
      WHERE release_id=? AND (phase<>'cancelled' OR ?='snatched') RETURNING acquisition_id AS id`)
      .get(phase,error,at,release,phase);
    if (!row) throw Error("Missing or cancelled release");
    return row.id;
  }

  authorize(release:string, authority:"request"|"independent") {
    if (!this.db.inTransaction || !this.db.run(`UPDATE lifecycle_release_sources SET
      authority=CASE WHEN authority IN ('unknown',?1) THEN ?1 ELSE 'both' END WHERE release_id=?2`,
      [authority,release]).changes) throw Error("Missing release authorization");
  }
}

// Start from membership, not the proof: a missing proof must not make
// a transfer-backed job look like an independent local import.
export const writerSource = (source:string, release:string) => `LEFT JOIN lifecycle_acquisition_transfers x
    ON x.acquisition_id=${source} AND (NOT EXISTS (
      SELECT 1 FROM lifecycle_source_pairs proof WHERE proof.acquisition_id=x.acquisition_id AND proof.release_id=${release})
      OR EXISTS (
      SELECT 1 FROM lifecycle_source_pairs pair WHERE pair.acquisition_id=x.acquisition_id
        AND pair.release_id=${release} AND pair.transfer_id=x.transfer_id))
  LEFT JOIN lifecycle_source_pairs p ON p.acquisition_id=x.acquisition_id
    AND p.transfer_id=x.transfer_id AND p.release_id=${release}
  LEFT JOIN lifecycle_transfers t ON t.id=p.transfer_id`;

// A shared registration keeps its first offer. A later consumer may have
// selected a different offer for the same transfer; pin that exact alias.
export const contributionOffer = `coalesce((SELECT substr(alias.release_id,7)
  FROM lifecycle_source_pairs alias WHERE alias.acquisition_id=d.acquisition_id
    AND alias.transfer_id=d.transfer_id AND alias.release_id GLOB 'offer:*'),
  (SELECT offer_key FROM lifecycle_transfers WHERE id=d.transfer_id))`;

export function grantDestination(db:Database, grant:{
  writer:number; part:number; acquisition:string; release:string; item:string; version:string|null; native:string; position:number|null;
  purpose:"allocate"|"report"|"selection"|"specific"|"repair"; request:number|null; review:boolean;
}) {
  if (!db.inTransaction) throw new Error("Writer destination requires a transaction");
  return db.run(`INSERT INTO lifecycle_contributions
    (job_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first,part,release_id)
    SELECT j.id,?2,?4,?6,t.id,?7,?8,?9,?10,?11 FROM jobs j
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=?2 AND i.item_id=?3
    ${writerSource("?2","?11")} AND t.native_id=?5
    WHERE j.id=?1 AND x.transfer_id IS t.id
      AND ((j.acquisition_id=?2 AND j.release_id IS NOT NULL) OR EXISTS (
        SELECT 1 FROM lifecycle_acquisition_items owner
        JOIN lifecycle_acquisitions a ON a.id=owner.acquisition_id
        WHERE owner.acquisition_id=j.acquisition_id AND owner.item_id=i.item_id
          AND owner.reserved=1 AND a.status='open'
          AND (?4 IS NOT NULL OR (?7='allocate' AND ?6 IS NULL AND t.id IS NOT NULL AND j.type='acquire'))
          AND (NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=?4 OR id=?4)
            OR EXISTS (SELECT 1 FROM lifecycle_choices c JOIN lifecycle_choice_parts slot ON slot.choice_id=c.id
              WHERE c.version_id=?4 AND c.owner_job_id=j.id AND slot.position=?6 AND slot.writer_job_id IS NULL AND slot.release_id IS NULL))))
      AND (?4 IS NULL OR (t.id IS NOT NULL AND EXISTS (
        SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=?4 AND v.item_id=i.item_id)))`,
    [grant.writer,grant.acquisition,grant.item,grant.version,grant.native,grant.position,grant.purpose,
      grant.request,Number(grant.review),grant.part,grant.release]).changes === 1;
}

// A single unplaced output can carry approval through restart. Derive its
// item and owner from the grant, never from the candidate's media metadata.
type Pending = {
  item:string; acquisitionId:string; part:number; release:string; transfer:string; contribution:number;
};
function pendingDestination(db:Database, writer:number, contribution:number) {
  const rows = db.query<Pending,[number,number]>(`
    SELECT i.item_id AS item,j.acquisition_id AS acquisitionId,d.part,d.release_id AS release,
      d.transfer_id AS transfer,d.id AS contribution
    FROM lifecycle_contributions d JOIN jobs j ON j.id=d.job_id
    JOIN lifecycle_release_sources s ON s.acquisition_id=d.acquisition_id AND s.release_id=d.release_id
    JOIN lifecycle_source_pairs p ON p.acquisition_id=s.acquisition_id AND p.release_id=s.release_id
      AND p.transfer_id=d.transfer_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=s.acquisition_id
    JOIN lifecycle_acquisition_items owner ON owner.acquisition_id=j.acquisition_id AND owner.item_id=i.item_id
    WHERE d.id=? AND j.id=? AND d.purpose='allocate' AND d.version_id IS NULL
      AND j.type='acquire' AND s.reason='upgrade' AND NOT EXISTS (
        SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=j.id AND release_id=d.release_id)
    LIMIT 2`).all(contribution,writer);
  return rows.length === 1 ? rows[0] : undefined;
}

function writableDestination(db:Database, writer:number, contribution:number) {
  if (!db.inTransaction) throw Error("Writer placement requires a transaction");
  const grant = pendingDestination(db,writer,contribution);
  if (!grant || !db.query(`SELECT 1 FROM lifecycle_acquisitions a JOIN lifecycle_acquisition_items i
      ON i.acquisition_id=a.id WHERE a.id=? AND a.status='open' AND i.item_id=? AND i.reserved=1`)
    .get(grant.acquisitionId,grant.item)) throw Error("Missing reserved destination");
  return grant;
}

function approval(db:Database, grant:Pending) {
  const rows = db.query<{reference:string;plan_json:string},[string,string,number]>(`
    SELECT e.reference,r.plan_json FROM lifecycle_events e JOIN lifecycle_rankings r ON r.ranking_id=e.reference
    WHERE e.item_id=? AND e.event='upgrade-approved' AND json_extract(r.plan_json,'$.acquisitionId')=?
      AND json_extract(r.plan_json,'$.contribution')=? LIMIT 2`)
    .all(grant.item,grant.acquisitionId,grant.contribution);
  if (!rows.length) return null;
  const {reference,plan_json} = rows[0]!;
  const plan = JSON.parse(plan_json);
  if (rows.length !== 1 || !plan?.candidate || fingerprint(plan) !== reference ||
      plan.part !== grant.part || plan.release !== grant.release || plan.transfer !== grant.transfer)
    throw Error("Conflicting destination approval");
  return {reference,candidate:plan.candidate as unknown};
}

export function destinationApproval(db:Database, writer:number, contribution:number) {
  const grant = pendingDestination(db,writer,contribution);
  return grant && approval(db,grant);
}

export function approveDestination(db:Database, writer:number, contribution:number, candidate:unknown) {
  const grant = writableDestination(db,writer,contribution);
  if (!candidate || approval(db,grant)) throw Error("Invalid destination approval");
  const {item,...binding} = grant;
  const plan = {...binding,candidate};
  const reference = new RankingStore(db).save(plan);
  db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES(?,'upgrade-approved',?,?)`,
    [item,reference,new Date().toISOString()]);
}

export function placeDestination(db:Database, writer:number, contribution:number, version:string, reference:string) {
  const grant = writableDestination(db,writer,contribution);
  if (!reference || approval(db,grant)?.reference !== reference ||
      db.run(`UPDATE lifecycle_contributions SET version_id=?1,position=0,purpose='selection'
        WHERE id=?2 AND job_id=?3 AND purpose='allocate' AND version_id IS NULL
          AND EXISTS (SELECT 1 FROM lifecycle_version_items WHERE version_id=?1 AND item_id=?4)
          AND NOT EXISTS (SELECT 1 FROM lifecycle_version_items WHERE version_id=?1 AND item_id<>?4)
          AND NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE id=?1 OR version_id=?1)
          AND NOT EXISTS (SELECT 1 FROM lifecycle_contributions WHERE version_id=?1)`,
        [version,contribution,writer,grant.item]).changes !== 1)
    throw Error("Invalid approved destination");
}
