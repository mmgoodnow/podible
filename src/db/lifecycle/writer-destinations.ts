import { typedGet, sql } from "@podible/database";
import { contributionOffer, grantDestination, writerSource } from "@podible/lifecycle/contributions";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookTransferIntent } from "@podible/application/book-search";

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

export function assignDestination(db:Database, writer:number, input:Destination, part=0, source?:number) {
  if (!db.inTransaction) throw new Error("Writer destination requires a transaction");
  const {manifestationId:edition, sequenceInManifestation:index, audioEditionRequestId:specific,
    repairReviewJobId:repair, userReportedIssue:report} = input;
  const self = source != null && specific === writer;
  const request = self ? undefined : specific ?? repair;
  if ((specific != null && repair != null) || (request != null && (!Number.isSafeInteger(request) || request < 1 || request >= writer)) ||
      (edition == null && (index != null || request != null)) || (edition != null && (report || index == null || !input.infoHash))) return false;
  const purpose = report ? "report" : specific && !self ? "specific" : repair ? "repair" : edition ? "selection" : "allocate";
  const facts = typedGet(db, sql<{acquisition:string; release:string; item:string; version:string|null; native:string}>`
    SELECT s.acquisition_id AS acquisition,s.release_id AS release,b.media_type||':'||b.book_id AS item,
      m.version_id AS version,lower(b.info_hash) AS native
    FROM operation_receipts j JOIN book_offers b ON b.id=coalesce(${source ?? null},j.release_id) AND b.book_id=j.book_id
    JOIN lifecycle_release_sources s ON s.release_id='book:'||b.id
    LEFT JOIN manifestation_keys m ON m.id=${edition ?? null} AND m.book_id=b.book_id AND m.kind=b.media_type
    WHERE j.id=${writer} AND ((${source ?? null} IS NULL AND j.type='import' AND j.acquisition_id=s.acquisition_id)
      OR (${source ?? null} IS NOT NULL AND j.type='acquire' AND j.acquisition_id='discovery:'||j.id
        AND (${edition ?? null} IS NOT NULL OR (${purpose}='allocate' AND ${Number(self)}=0 AND b.info_hash=${input.infoHash ?? null} AND s.reason='upgrade'))
        AND ${Number(self)}=(json_extract(j.payload_json,'$.audioEdition') IS NOT NULL) AND (${Number(self)}=0 OR b.media_type='audio')))
      AND (${purpose}<>'report' OR j.type='import')
      AND (${edition ?? null} IS NULL OR (m.version_id IS NOT NULL AND b.info_hash=${input.infoHash ?? null}))
      AND (${request ?? null} IS NULL OR EXISTS (SELECT 1 FROM operation_receipts p WHERE p.id=${request ?? null} AND p.book_id=j.book_id AND
        ((${purpose}='specific' AND p.type='acquire' AND b.media_type='audio') OR (${purpose}='repair' AND p.type='import'))))`);
  return !!facts && grantDestination(db,{...facts,writer,part,position:index ?? null,purpose,request:request ?? null,
    review:!!(input.preferAgentFirst || input.preferAgentImport)});
}

// A single manually selected volume can target a nonzero position without
// owning the edition. A multipart writer must instead prove its exact slot.
export const inlineDestination = `(j.type='acquire' AND j.acquisition_id='discovery:'||j.id
  AND d.transfer_id=t.id AND (
    (d.purpose='allocate' AND d.version_id IS NULL AND NOT EXISTS (
      SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=j.id AND release_id=d.release_id))
    OR (d.version_id IS NOT NULL AND (
    (NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=d.version_id OR id=d.version_id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts slot
        WHERE slot.writer_job_id=j.id AND slot.release_id=d.release_id)
      AND ((d.position=0 AND EXISTS (SELECT 1 FROM lifecycle_versions v
        WHERE v.id=d.version_id AND v.coordinator_id=j.acquisition_id))
        OR (d.position>0 AND EXISTS (SELECT 1 FROM lifecycle_rankings r
          WHERE r.ranking_id=json_extract(j.payload_json,'$.fixedSelection')
            AND json_extract(r.plan_json,'$.acquisitionId')='manual-book'
            AND json_extract(r.plan_json,'$.bookId')=j.book_id
            AND json_array_length(r.plan_json,'$.selection.parts')=1
            AND 'book:'||json_extract(r.plan_json,'$.manifestationId')=d.version_id
            AND json_extract(r.plan_json,'$.sequenceInManifestation')=d.position))))
    OR EXISTS (SELECT 1 FROM lifecycle_choices c JOIN lifecycle_choice_parts slot ON slot.choice_id=c.id
      WHERE c.owner_job_id=j.id AND c.version_id=d.version_id AND slot.position=d.position
        AND slot.writer_job_id=j.id AND slot.transfer_id=t.id
        AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts sibling
          WHERE sibling.choice_id=c.id AND sibling.writer_job_id<>j.id)
        AND slot.offer=${contributionOffer} AND slot.release_id=d.release_id)))))`;

export const selfRequest = `j.type='acquire' AND d.purpose='selection'
  AND json_extract(j.payload_json,'$.audioEdition') IS NOT NULL`;

type RecordRow = {transfer:string|null; releaseId:number; contributionId:number; purpose:string; edition:number|null; position:number|null; request:number|null; hash:string; review_first:number};

export function writerDestination(db:Database, job:Writer, part=0) {
  const row = typedGet(db, sql<RecordRow>`SELECT d.transfer_id AS transfer,b.id AS releaseId,d.id AS contributionId,d.purpose,m.id AS edition,
    d.position,CASE WHEN ${sql.raw(selfRequest)} AND b.media_type='audio' THEN j.id ELSE d.requested_by END AS request,
    b.info_hash AS hash,d.review_first FROM lifecycle_contributions d
    JOIN operation_receipts j ON j.id=d.job_id
    JOIN book_offers b ON b.book_id=j.book_id AND 'book:'||b.id=d.release_id
    JOIN lifecycle_release_sources s ON s.release_id=d.release_id AND s.acquisition_id=d.acquisition_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=d.acquisition_id AND i.item_id=b.media_type||':'||b.book_id
    LEFT JOIN manifestation_keys m ON m.version_id=d.version_id AND m.book_id=b.book_id AND m.kind=b.media_type
    ${sql.raw(writerSource("d.acquisition_id","d.release_id"))} AND t.native_id=lower(b.info_hash)
    WHERE d.purpose<>'history' AND d.part=${part} AND j.id=${job.id} AND j.type=${job.type} AND j.book_id=${job.book_id} AND j.release_id IS ${job.release_id}
      AND ((j.type IN ('download','import') AND j.release_id=b.id AND j.acquisition_id=d.acquisition_id) OR ${sql.raw(inlineDestination)})
      AND x.transfer_id IS t.id AND d.transfer_id IS t.id AND (d.version_id IS NULL OR (
      t.id IS NOT NULL AND m.id IS NOT NULL AND EXISTS (SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=m.version_id AND v.item_id=i.item_id)
    ))`);
  if (!row) return null;
  const grant = {
    transfer:row.transfer ?? undefined,releaseId:row.releaseId,contributionId:row.contributionId,infoHash:row.hash, manifestationId:row.edition, sequenceInManifestation:row.position,
    audioEditionRequestId:row.purpose==="specific" || row.request===job.id ? row.request! : undefined,
    repairReviewJobId:row.purpose==="repair" ? row.request! : undefined,
    userReportedIssue:row.purpose==="report",
    preferAgentFirst:!!row.review_first, preferAgentImport:!!row.review_first,
  };
  // Routing belongs only to the grant, never the retryable command.
  if (job.type !== 'acquire' && job.payload_json) {
    let input:Destination;
    try { input = command.parse(JSON.parse(job.payload_json)); } catch { return null; }
    if ((input.infoHash && input.infoHash !== grant.infoHash) || !!input.userReportedIssue !== grant.userReportedIssue) return null;
    if (Object.keys(placement.shape).some(key => Object.hasOwn(input,key))) return null;
  }
  return grant;
}

export function requireDestination(db:Database, job:Writer, part=0) {
  if (job.type !== "import" && job.type !== "acquire") throw new Error("Not an active writer type");
  const assigned = writerDestination(db,job,part);
  if (!assigned) throw new Error("Missing or conflicting writer destination");
  return assigned;
}
