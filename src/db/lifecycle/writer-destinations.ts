import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookTransferIntent } from "../../media/book-search";
import { PENDING_EDITION_SCORE } from "../../library/asset-selection";

// A slot reserves a place in an ordered choice. A destination is the
// immutable grant to one writer, including after that slot is reassigned.
// Neither is proof of an output: that still requires the file inventory.
const schema = `CREATE TABLE lifecycle_writer_destinations(
  job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
  acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions ON DELETE CASCADE,
  version_id TEXT REFERENCES lifecycle_versions ON DELETE CASCADE,
  position INTEGER CHECK(position>=0),
  transfer_id TEXT REFERENCES lifecycle_transfers ON DELETE CASCADE,
  purpose TEXT NOT NULL CHECK(purpose IN ('allocate','report','selection','specific','repair')),
  requested_by INTEGER REFERENCES jobs(id) ON DELETE CASCADE,
  review_first INTEGER NOT NULL CHECK(review_first IN (0,1)),
  CHECK((version_id IS NULL)=(position IS NULL)),
  CHECK((version_id IS NULL)=(purpose IN ('allocate','report'))),
  CHECK((requested_by IS NOT NULL)=(purpose IN ('specific','repair'))),
  CHECK(requested_by<job_id)
) STRICT;
CREATE INDEX lifecycle_destination_versions ON lifecycle_writer_destinations(version_id,position);`;

const placement = bookTransferIntent.pick({manifestationId:true,sequenceInManifestation:true,
  audioEditionRequestId:true,repairReviewJobId:true});
const command = placement.extend({infoHash:z.string().optional(),userReportedIssue:z.boolean().optional(),
  preferAgentImport:z.boolean().optional(),preferAgentFirst:z.boolean().optional()});
type Destination = z.infer<typeof command>;
type Writer = {id:number; type:string; book_id:number|null; release_id:number|null; payload_json:string|null};

// Separate the grant from disposable command options before enqueueing.
export function splitDestination(payload:unknown) {
  const grant = command.parse(payload ?? {});
  const options = {...(payload as Record<string,unknown>)};
  for (const key of Object.keys(placement.shape)) delete options[key];
  return {grant,options};
}

export function assignDestination(db:Database, writer:number, input:Destination) {
  if (!db.inTransaction) throw new Error("Writer destination requires a transaction");
  const {manifestationId:edition, sequenceInManifestation:index, audioEditionRequestId:specific,
    repairReviewJobId:repair, userReportedIssue:report} = input;
  const request = specific ?? repair;
  if ((specific != null && repair != null) || (request != null && (!Number.isSafeInteger(request) || request < 1 || request >= writer)) ||
      (edition == null && (index != null || request != null)) || (edition != null && (report || index == null || !input.infoHash))) return false;
  const purpose = report ? "report" : specific ? "specific" : repair ? "repair" : edition ? "selection" : "allocate";
  const result = db.run(`INSERT INTO lifecycle_writer_destinations
    (job_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first)
    SELECT j.id,j.acquisition_id,m.version_id,?3,t.id,?4,?5,?7 FROM jobs j
    JOIN book_offers b ON b.id=j.release_id AND b.book_id=j.book_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=j.acquisition_id AND i.item_id=b.media_type||':'||b.book_id
    LEFT JOIN manifestation_keys m ON m.id=?2 AND m.book_id=b.book_id AND m.kind=b.media_type
    LEFT JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=j.acquisition_id
    LEFT JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.native_id=b.info_hash
    WHERE j.id=?1 AND j.type IN ('download','import') AND j.acquisition_id='book:'||b.id
      AND (?4<>'report' OR j.type='import')
      AND (?2 IS NULL OR (m.id IS NOT NULL AND b.info_hash=?6 AND t.id IS NOT NULL
        AND EXISTS (SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=m.version_id AND v.item_id=i.item_id)))
      AND (?5 IS NULL OR EXISTS (SELECT 1 FROM jobs p WHERE p.id=?5 AND p.book_id=j.book_id AND
        ((?4='specific' AND p.type='acquire' AND b.media_type='audio') OR (?4='repair' AND p.type='import'))))`,
    [writer,edition ?? null,index ?? null,purpose,request ?? null,input.infoHash ?? null,
      Number(!!(input.preferAgentFirst || input.preferAgentImport))]);
  return result.changes === 1;
}

const standalone = z.union([z.object({basePath:z.string().min(1)}),
  z.object({selectedPaths:z.array(z.string().min(1)).nonempty()})]);

// Old commands don't distinguish a lost placement from "choose a new
// edition". Require independent evidence before carrying either right over.
function previousAssignments(db:Database) {
  const occupied = db.query(`SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=?1
    UNION ALL SELECT 1 FROM lifecycle_job_handoffs WHERE job_id=?1
    UNION ALL SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id='book:'||?2`);
  const slot = db.query(`SELECT 1 FROM manifestation_keys m JOIN lifecycle_versions v ON v.id=m.version_id
    JOIN jobs j ON j.id=?1
    LEFT JOIN lifecycle_choices c ON c.version_id=v.id
    LEFT JOIN lifecycle_choice_parts p ON p.choice_id=c.id AND p.position=?3
    WHERE m.id=?2 AND (c.id IS NULL OR (p.writer_job_id=j.id AND p.release_id=j.acquisition_id
      AND EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers x
        WHERE x.acquisition_id=j.acquisition_id AND x.transfer_id=p.transfer_id)))
    AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts other WHERE other.writer_job_id=j.id
      AND (other.choice_id IS NOT c.id OR other.position<>?3))
    AND (c.id IS NOT NULL OR v.coordinator_id IS NULL OR EXISTS (
      SELECT 1 FROM lifecycle_job_handoffs h JOIN jobs parent ON parent.id=h.previous_job_id
      WHERE h.job_id=j.id AND parent.acquisition_id=v.coordinator_id))
    AND ((m.preferred_score=?4 AND NOT EXISTS (SELECT 1 FROM lifecycle_publications WHERE version_id=v.id)
      AND NOT EXISTS (SELECT 1 FROM assets WHERE manifestation_id=m.id AND sequence_in_manifestation=?3))
      OR EXISTS (SELECT 1 FROM book_import_outputs o JOIN assets a ON a.id=o.asset_id
        WHERE o.job_id=j.id AND a.manifestation_id=m.id AND a.sequence_in_manifestation=?3
          AND a.source_release_id=j.release_id))`);
  const claims = db.query<{key:string;value_json:string},[number]>(`SELECT key,value_json FROM app_state
    WHERE key IN ('book-quality-upgrade:'||?1,'book-quality-repair:'||?1)
      OR (key GLOB 'book-audio-edition-request:*' AND CASE WHEN json_valid(value_json)
        THEN value_json ->> '$.candidate.id'=?1 END)`);
  return (job:Writer, input:Destination, raw:unknown) => {
    const {manifestationId:id,sequenceInManifestation:index,audioEditionRequestId:audio,repairReviewJobId:repair} = input;
    if (!id) return job.type==="import" && (input.userReportedIssue ||
      (standalone.safeParse(raw).success && !occupied.get(job.id,job.release_id)));
    if (index == null || !slot.get(job.id,id,index,PENDING_EDITION_SCORE)) return false;
    const evidence = claims.all(id);
    if (!evidence.length) return !audio && !repair && !!db.query(
      "SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=?").get(job.id);
    if (evidence.length !== 1) return false;
    const {key,value_json} = evidence[0]!;
    let state;
    try { state = JSON.parse(value_json); } catch { return false; }
    if (state?.bookId !== job.book_id) return false;
    if (audio) {
      const part = state.candidate?.parts?.[index];
      return key==="book-audio-edition-request:"+audio && index<state.candidate.count &&
        part?.releaseId===job.release_id && (part.importJobId ?? part.downloadJobId)===job.id;
    }
    return key===(repair ? "book-quality-repair:" : "book-quality-upgrade:")+id &&
      state.candidateId===id && state.reviewJobId===repair && index<state.parts;
  };
}

// Read legacy instructions once, never on a subsequent startup. An
// unverifiable instruction must not become permission to allocate a version.
export function installDestinations(db:Database) {
  if (db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_writer_destinations'").get()) return;
  db.exec(schema);
  const proven = previousAssignments(db);
  const rows = db.query<Writer,[]>(`SELECT id,type,book_id,release_id,payload_json FROM jobs
    WHERE type IN ('download','import') AND release_id IS NOT NULL`);
  for (const job of rows.iterate()) {
    let raw:unknown;
    try { raw = JSON.parse(job.payload_json ?? "{}"); } catch { continue; }
    const input = command.safeParse(raw);
    if (input.success && proven(job,input.data,raw)) assignDestination(db,job.id,input.data);
  }
}

type RecordRow = {purpose:string; edition:number|null; position:number|null; request:number|null; hash:string; review_first:number};

export function writerDestination(db:Database, job:Writer) {
  const row = db.query<RecordRow,[number,string,number|null,number|null]>(`SELECT d.purpose,m.id AS edition,
    d.position,d.requested_by AS request,b.info_hash AS hash,d.review_first FROM lifecycle_writer_destinations d
    JOIN jobs j ON j.id=d.job_id AND j.acquisition_id=d.acquisition_id
    JOIN book_offers b ON b.id=j.release_id AND b.book_id=j.book_id AND 'book:'||b.id=d.acquisition_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=d.acquisition_id AND i.item_id=b.media_type||':'||b.book_id
    LEFT JOIN manifestation_keys m ON m.version_id=d.version_id AND m.book_id=b.book_id AND m.kind=b.media_type
    WHERE j.id=? AND j.type=? AND j.book_id=? AND j.release_id=? AND (d.version_id IS NULL OR (
      m.id IS NOT NULL AND EXISTS (SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=m.version_id AND v.item_id=i.item_id)
      AND EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers x JOIN lifecycle_transfers t ON t.id=x.transfer_id
        WHERE x.acquisition_id=d.acquisition_id AND x.transfer_id=d.transfer_id AND t.native_id=b.info_hash)
    ))`).get(job.id,job.type,job.book_id,job.release_id);
  if (!row) return null;
  const grant = {
    infoHash:row.hash, manifestationId:row.edition, sequenceInManifestation:row.position,
    audioEditionRequestId:row.purpose==="specific" ? row.request! : undefined,
    repairReviewJobId:row.purpose==="repair" ? row.request! : undefined,
    userReportedIssue:row.purpose==="report",
    preferAgentFirst:!!row.review_first, preferAgentImport:!!row.review_first,
  };
  // Older commands can still carry routing fields. They can contradict
  // the assignment, never establish it or redirect a new writer.
  if (job.payload_json) {
    let input:Destination;
    try { input = command.parse(JSON.parse(job.payload_json)); } catch { return null; }
    if ((input.infoHash && input.infoHash !== grant.infoHash) || !!input.userReportedIssue !== grant.userReportedIssue) return null;
    if (Object.keys(placement.shape).some(key => Object.hasOwn(input,key)) &&
        (input.manifestationId !== grant.manifestationId || input.sequenceInManifestation !== grant.sequenceInManifestation ||
        input.audioEditionRequestId !== grant.audioEditionRequestId || input.repairReviewJobId !== grant.repairReviewJobId)) return null;
  }
  return grant;
}

export function requireDestination(db:Database, job:Writer) {
  const assigned = writerDestination(db,job);
  if (!assigned) throw new Error("Missing or conflicting writer destination");
  return assigned;
}
