import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookTransferIntent } from "../../media/book-search";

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

// Start from membership, not the proof: a missing proof must not make
// a transfer-backed job look like an independent local import.
const writerSource = `LEFT JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=j.acquisition_id
  LEFT JOIN lifecycle_source_pairs p ON p.acquisition_id=x.acquisition_id
    AND p.transfer_id=x.transfer_id AND p.release_id=j.acquisition_id
  LEFT JOIN lifecycle_transfers t ON t.id=p.transfer_id AND t.native_id=lower(b.info_hash)`;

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
    ${writerSource}
    WHERE j.id=?1 AND j.type IN ('download','import') AND j.acquisition_id='book:'||b.id
      AND x.transfer_id IS t.id
      AND (?4<>'report' OR j.type='import')
      AND (?2 IS NULL OR (m.id IS NOT NULL AND b.info_hash=?6 AND t.id IS NOT NULL
        AND EXISTS (SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=m.version_id AND v.item_id=i.item_id)))
      AND (?5 IS NULL OR EXISTS (SELECT 1 FROM jobs p WHERE p.id=?5 AND p.book_id=j.book_id AND
        ((?4='specific' AND p.type='acquire' AND b.media_type='audio') OR (?4='repair' AND p.type='import'))))`,
    [writer,edition ?? null,index ?? null,purpose,request ?? null,input.infoHash ?? null,
      Number(!!(input.preferAgentFirst || input.preferAgentImport))]);
  return result.changes === 1;
}

type RecordRow = {purpose:string; edition:number|null; position:number|null; request:number|null; hash:string; review_first:number};

export function writerDestination(db:Database, job:Writer) {
  const row = db.query<RecordRow,[number,string,number|null,number|null]>(`SELECT d.purpose,m.id AS edition,
    d.position,d.requested_by AS request,b.info_hash AS hash,d.review_first FROM lifecycle_writer_destinations d
    JOIN jobs j ON j.id=d.job_id AND j.acquisition_id=d.acquisition_id
    JOIN book_offers b ON b.id=j.release_id AND b.book_id=j.book_id AND 'book:'||b.id=d.acquisition_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=d.acquisition_id AND i.item_id=b.media_type||':'||b.book_id
    LEFT JOIN manifestation_keys m ON m.version_id=d.version_id AND m.book_id=b.book_id AND m.kind=b.media_type
    ${writerSource}
    WHERE j.id=? AND j.type=? AND j.book_id=? AND j.release_id=?
      AND x.transfer_id IS t.id AND d.transfer_id IS t.id AND (d.version_id IS NULL OR (
      t.id IS NOT NULL AND m.id IS NOT NULL AND EXISTS (SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=m.version_id AND v.item_id=i.item_id)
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
