import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";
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

export function sourceOrigin(db:Database, release:string) {
  const row = typedGet(db, dbSql.selectFrom("lifecycle_release_sources")
    .select(["acquisition_id", "part", "authority"]).where("release_id", "=", release));
  if (!row) throw Error("Missing release origin");
  return row;
}

export class SourceStore {
  constructor(private db:Database) {}

  add(owner:string, release:string, reason:string, phase:string, at:string) {
    if (!this.db.inTransaction) throw Error("Expected source transaction");
    typedRun(this.db, dbSql.insertInto("lifecycle_release_sources")
      .columns(["release_id", "acquisition_id", "part", "reason", "phase", "created_at", "updated_at"])
      .expression(eb => eb.selectFrom("lifecycle_release_sources").select([
        eb.val(release).as("release_id"), eb.val(owner).as("acquisition_id"),
        sql<number>`coalesce(max(part)+1,0)`.as("part"), eb.val(reason).as("reason"), eb.val(phase).as("phase"),
        eb.val(at).as("created_at"), eb.val(at).as("updated_at"),
      ]).where("acquisition_id", "=", owner)));
  }

  progress(release:string,phase:string,error:string|null,at:string) {
    if (!this.db.inTransaction) throw Error("Expected source transaction");
    const row = typedGet(this.db, dbSql.updateTable("lifecycle_release_sources").set({ phase, error, updated_at: at })
      .where("release_id", "=", release).$if(phase !== "snatched", q => q.where("phase", "!=", "cancelled"))
      .returning("acquisition_id as id"));
    if (!row) throw Error("Missing or cancelled release");
    return row.id;
  }

  authorize(release:string, authority:"request"|"independent") {
    if (!this.db.inTransaction || !typedRun(this.db, dbSql.updateTable("lifecycle_release_sources")
      .set(eb => ({ authority: eb.case().when("authority", "in", ["unknown", authority]).then(authority).else("both").end() }))
      .where("release_id", "=", release)).changes) throw Error("Missing release authorization");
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

// Appending preserves the choice coordinator, while the additional release
// remains attributable to the new acquisition that actually supplied it.
export function grantRecordingAppend(db: Database, input: {
  owner: number; writer: number; version: string; publisher: string; item: string; position: number;
  source: { acquisition: string; transfer: string; release: string; offer: string };
}) {
  if (!db.inTransaction) throw Error("Recording extension requires a transaction");
  const {owner,writer,version,publisher,item,position,source} = input;
  if (typedRun(db, sql`
    INSERT INTO lifecycle_contributions
      (job_id,part,version_id,position,acquisition_id,transfer_id,release_id,purpose,review_first)
    SELECT ${owner},${position},${version},${position},s.acquisition_id,s.transfer_id,s.release_id,'selection',0
    FROM lifecycle_source_pairs s JOIN lifecycle_release_sources r USING(acquisition_id,release_id)
    JOIN lifecycle_transfers t ON t.id=s.transfer_id AND t.registration_id IS NOT NULL
    JOIN jobs j ON j.id=${writer} AND j.acquisition_id=s.acquisition_id AND j.type='acquire'
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id AND a.status='open'
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id AND m.reserved=1 AND m.item_id=${item}
    JOIN lifecycle_publications p ON p.item_id=m.item_id AND p.status='active' AND p.publisher_id=${publisher}
    JOIN lifecycle_choices c ON c.version_id=p.version_id AND c.owner_job_id=${owner}
    JOIN lifecycle_choice_parts slot ON slot.choice_id=c.id AND slot.position=${position}
    WHERE p.version_id=${version} AND slot.writer_job_id IS NULL AND slot.offer=${source.offer}
      AND s.acquisition_id=${source.acquisition} AND s.release_id=${source.release}
      AND s.transfer_id=${source.transfer} AND t.offer_key=slot.offer AND r.phase NOT IN ('cancelled','failed')`).changes !== 1)
    throw Error("Unbound recording extension");
}

export function grantDestination(db:Database, grant:{
  writer:number; part:number; acquisition:string; release:string; item:string; version:string|null; native:string; position:number|null;
  purpose:"allocate"|"report"|"selection"|"specific"|"repair"; request:number|null; review:boolean;
}) {
  if (!db.inTransaction) throw new Error("Writer destination requires a transaction");
  const { writer, acquisition, item, version, native, position, purpose, request, review, part, release } = grant;
  return typedRun(db, sql`INSERT INTO lifecycle_contributions
    (job_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first,part,release_id)
    SELECT j.id,${acquisition},${version},${position},t.id,${purpose},${request},${Number(review)},${part},g.release_id FROM jobs j
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=${acquisition} AND i.item_id=${item}
    CROSS JOIN (SELECT ${release} AS release_id) g
    ${sql.raw(writerSource("i.acquisition_id","g.release_id"))} AND t.native_id=${native}
    WHERE j.id=${writer} AND x.transfer_id IS t.id
      AND ((j.acquisition_id=${acquisition} AND j.release_id IS NOT NULL) OR EXISTS (
        SELECT 1 FROM lifecycle_acquisition_items owner
        JOIN lifecycle_acquisitions a ON a.id=owner.acquisition_id
        WHERE owner.acquisition_id=j.acquisition_id AND owner.item_id=i.item_id
          AND owner.reserved=1 AND a.status='open'
          AND (${version} IS NOT NULL OR (${purpose}='allocate' AND ${position} IS NULL AND t.id IS NOT NULL AND j.type='acquire'))
          AND (NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=${version} OR id=${version})
            OR EXISTS (SELECT 1 FROM lifecycle_choices c JOIN lifecycle_choice_parts slot ON slot.choice_id=c.id
              WHERE c.version_id=${version} AND c.owner_job_id=j.id AND slot.position=${position} AND slot.writer_job_id IS NULL AND slot.release_id IS NULL))))
      AND (${version} IS NULL OR (t.id IS NOT NULL AND EXISTS (
        SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=${version} AND v.item_id=i.item_id)))`).changes === 1;
}

// A single unplaced output can carry approval through restart. Derive its
// item and owner from the grant, never from the candidate's media metadata.
type Pending = {
  item:string; acquisitionId:string; part:number; release:string; transfer:string; contribution:number;
};
function pendingDestination(db:Database, writer:number, contribution:number) {
  const rows = typedAll(db, sql<Pending>`
    SELECT i.item_id AS item,j.acquisition_id AS acquisitionId,d.part,d.release_id AS release,
      d.transfer_id AS transfer,d.id AS contribution
    FROM lifecycle_contributions d JOIN jobs j ON j.id=d.job_id
    JOIN lifecycle_release_sources s ON s.acquisition_id=d.acquisition_id AND s.release_id=d.release_id
    JOIN lifecycle_source_pairs p ON p.acquisition_id=s.acquisition_id AND p.release_id=s.release_id
      AND p.transfer_id=d.transfer_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=s.acquisition_id
    JOIN lifecycle_acquisition_items owner ON owner.acquisition_id=j.acquisition_id AND owner.item_id=i.item_id
    WHERE d.id=${contribution} AND j.id=${writer} AND d.purpose='allocate' AND d.version_id IS NULL
      AND j.type='acquire' AND s.reason='upgrade' AND NOT EXISTS (
        SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=j.id AND release_id=d.release_id)
    LIMIT 2`);
  return rows.length === 1 ? rows[0] : undefined;
}

function writableDestination(db:Database, writer:number, contribution:number) {
  if (!db.inTransaction) throw Error("Writer placement requires a transaction");
  const grant = pendingDestination(db,writer,contribution);
  if (!grant || !typedGet(db, dbSql.selectFrom("lifecycle_acquisitions as a")
    .innerJoin("lifecycle_acquisition_items as i", "i.acquisition_id", "a.id").select("a.id")
    .where("a.id", "=", grant.acquisitionId).where("a.status", "=", "open")
    .where("i.item_id", "=", grant.item).where("i.reserved", "=", 1))) throw Error("Missing reserved destination");
  return grant;
}

function approval(db:Database, grant:Pending) {
  const rows = typedAll(db, dbSql.selectFrom("lifecycle_events as e")
    .innerJoin("lifecycle_rankings as r", "r.ranking_id", "e.reference").select(["e.reference", "r.plan_json"])
    .where("e.item_id", "=", grant.item).where("e.event", "=", "upgrade-approved")
    .where(sql<string>`json_extract(r.plan_json,'$.acquisitionId')`, "=", grant.acquisitionId)
    .where(sql<number>`json_extract(r.plan_json,'$.contribution')`, "=", grant.contribution).limit(2));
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
  typedRun(db, dbSql.insertInto("lifecycle_events")
    .values({ item_id: item, event: "upgrade-approved", reference, occurred_at: new Date().toISOString() }));
}

export function placeDestination(db:Database, writer:number, contribution:number, version:string, reference:string) {
  const grant = writableDestination(db,writer,contribution);
  if (!reference || approval(db,grant)?.reference !== reference ||
      typedRun(db, sql`UPDATE lifecycle_contributions SET version_id=${version},position=0,purpose='selection'
        WHERE id=${contribution} AND job_id=${writer} AND purpose='allocate' AND version_id IS NULL
          AND EXISTS (SELECT 1 FROM lifecycle_version_items WHERE version_id=${version} AND item_id=${grant.item})
          AND NOT EXISTS (SELECT 1 FROM lifecycle_version_items WHERE version_id=${version} AND item_id<>${grant.item})
          AND NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE id=${version} OR version_id=${version})
          AND NOT EXISTS (SELECT 1 FROM lifecycle_contributions WHERE version_id=${version})`).changes !== 1)
    throw Error("Invalid approved destination");
}
