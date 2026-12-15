import { AttemptStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookFormats, bookJobs, type BookFormat } from "../../media/formats";
import { bookSearchOptions, bookTransferIntent, directedSearch, hasPendingBookAdd } from "../../media/book-search";
import { usesLifecycle } from "./installation";
import { linkJob, reservationWriter, reservedJobs } from "./job-links";
import type { AcquisitionParts } from "./parts";
import type { JobRow } from "../../app-types";

const attachment = bookTransferIntent.pick({audioEditionRequestId:true,repairReviewJobId:true});
const request = bookSearchOptions.extend({
  ...attachment.shape,
  media: z.array(z.enum(bookFormats)).optional(),
  audioEdition: z.unknown().optional(),
  feedCandidateIds: z.unknown().optional(),
});
type Search = { id:number; book_id:number; payload_json:string|null; created_at:string };

function specificAttachment(input: z.infer<typeof attachment>) {
  return input.audioEditionRequestId !== undefined || input.repairReviewJobId !== undefined;
}

function scope(payload: string|null) {
  const input = request.parse(JSON.parse(payload ?? "{}"));
  return {
    media: input.media?.length ? [...new Set(input.media)] : bookFormats,
    specific: directedSearch(input) || specificAttachment(input) || input.audioEdition !== undefined ||
      input.feedCandidateIds !== undefined,
    independent: input.oneShot === true || specificAttachment(input) || input.audioEdition !== undefined,
  };
}

export function reservation(job: Pick<Search, "id" | "book_id" | "payload_json">) {
  const { media, specific, independent } = scope(job.payload_json);
  return {
    id: "discovery:" + job.id,
    reason: specific ? "specific-discovery" : "discovery",
    authority: independent ? "independent" as const : "request" as const,
    itemIds: media.map(format => format + ":" + job.book_id),
  };
}

// The search precedes any chosen release. Multipart downloads each keep
// their own transfer attempt; selection ends when the handoff commits.
export function linkDiscovery(db: Database, job: Search) {
  const attempt = reservation(job);
  new AttemptStore(db).start({ ...attempt, createdAt:job.created_at });
  linkJob(db,job.id,attempt.id);
}

export function assertDiscovery(db: Database, job: Search) {
  if (!usesLifecycle(db)) return;
  const { id, reason, itemIds } = reservation(job);
  const rows = db.query<{item_id:string},[number,string,string]>(`
    SELECT m.item_id FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id
    WHERE j.id=? AND a.id=? AND a.reason=? AND a.status='open'`).all(job.id,id,reason);
  if (rows.length !== itemIds.length || rows.some(row => !itemIds.includes(row.item_id)))
    throw new Error("Book search no longer matches its reservation");
}

export function importDiscovery(db: Database) {
  // The old client could retry a transfer without changing the last failed
  // release phase. Preserve that diagnostic but restore its live ownership.
  db.exec(`UPDATE lifecycle_acquisitions SET status='open',finished_at=NULL
    WHERE status='finished' AND phase='failed' AND id IN (
      SELECT j.acquisition_id FROM jobs j JOIN job_executions e ON e.job_id=j.id
      JOIN operations o ON o.id=e.run_id AND o.status IN ('ready','running','waiting')
      WHERE j.type IN ('download','import') AND j.release_id IS NOT NULL)`);
  const archive = db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'").get();
  const batch = db.query<Search & { status:string|null; at:string|null; state_json:string|null },[number]>(`
    SELECT j.id,j.book_id,j.payload_json,j.created_at,o.state_json,
      coalesce(o.status,${archive ? "h.status" : "NULL"}) AS status,
      coalesce(strftime('%Y-%m-%dT%H:%M:%fZ',o.updated_ms/1000.0,'unixepoch'),${archive ? "h.updated_at" : "NULL"}) AS at
    FROM jobs j LEFT JOIN job_executions e ON e.job_id=j.id LEFT JOIN operations o ON o.id=e.run_id
    ${archive ? "LEFT JOIN terminal_history h ON h.job_id=j.id AND h.run_id=e.run_id AND h.generation=j.execution_generation AND h.type=j.type" : ""}
    WHERE j.type='acquire' AND j.book_id IS NOT NULL AND j.release_id IS NULL AND j.acquisition_id IS NULL
      AND j.id>?
    ORDER BY j.id LIMIT 256`);
  const attempts = new AttemptStore(db);
  let cursor = 0;
  for (;;) {
    const rows = batch.all(cursor);
    if (!rows.length) return;
    for (const row of rows) {
      linkDiscovery(db,row);
      if (row.state_json) releaseHandedOff(db,"discovery:" + row.id,row.book_id,row.state_json);
      if (row.status === "succeeded" || row.status === "done" || row.status === "cancelled" ||
          (row.status === "failed" && !hasPendingBookAdd(row.state_json)))
        attempts.finish("discovery:" + row.id,row.at ?? row.created_at,row.status === "cancelled" ? "cancelled" : "finished");
      cursor = row.id;
    }
  }
}

// A waiting sibling can leave the parent alive for hours. The queued
// format belongs to its transfer now, even if that transfer later fails.
function releaseHandedOff(db: Database, id: string, book: number, checkpoint: string) {
  const state = z.record(z.string(),z.unknown()).parse(JSON.parse(checkpoint));
  new AttemptStore(db).handoff(id,bookFormats.filter(format => state[format] === "queued")
    .map(format => format + ":" + book));
}

export function syncDiscovery(db: Database, runId: string, kind: string,
  change: { status?:string; updated_ms:number; state_json?:string|null }) {
  if (kind !== bookJobs.acquire || !usesLifecycle(db)) return;
  const link = db.query<{id:string;book_id:number},[string]>(`
    SELECT a.id,j.book_id FROM job_executions e JOIN jobs j ON j.id=e.job_id
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    WHERE e.run_id=? AND a.reason IN ('discovery','specific-discovery')`).get(runId);
  if (!link) return;
  if (change.state_json) releaseHandedOff(db,link.id,link.book_id,change.state_json);
  const { status } = change;
  if (status === "failed") {
    const checkpoint = change.state_json === undefined
      ? db.query<{state_json:string|null},[string]>("SELECT state_json FROM operations WHERE id=?").get(runId)!.state_json
      : change.state_json;
    if (hasPendingBookAdd(checkpoint)) return;
  }
  if (status === "done" || status === "failed" || status === "cancelled")
    new AttemptStore(db).finish(link.id,new Date(change.updated_ms).toISOString(),status === "cancelled" ? "cancelled" : "finished");
}

type ChoiceJob = Pick<JobRow,"id"|"type"|"book_id"|"release_id"|"payload_json">;

// The worker's serialized instructions are not authority to change a
// durable writer's destination, or to reclaim a slot after replacement.
export function bookChoice(db:Database, choices:AcquisitionParts|null, job:ChoiceJob) {
  if (!choices || job.type !== bookJobs.download) return null;
  const current = choices.delegateFor("book:"+job.release_id);
  if (current && current.writer !== job.id) throw new Error("Ordered part has been replaced");
  const intent = bookTransferIntent.parse(JSON.parse(job.payload_json ?? "{}"));
  const group = choices.delegated(job.id) ?? (intent.manifestationId ? choices.get("book:"+intent.manifestationId) : null);
  if (!group) return null;
  const slot = group.slots[intent.sequenceInManifestation ?? -1];
  if (!slot || slot.role !== "delegate" || slot.writer !== job.id || slot.release !== "book:"+job.release_id ||
      group.version !== "book:"+intent.manifestationId || !intent.infoHash ||
      !db.query(`SELECT 1 FROM book_offers b JOIN lifecycle_transfers t ON t.native_id=b.info_hash
        JOIN manifestation_keys m ON m.book_id=b.book_id AND m.kind=b.media_type
        WHERE b.id=? AND b.book_id=? AND b.info_hash=? AND t.id=? AND m.version_id=?`)
        .get(job.release_id,job.book_id,intent.infoHash,slot.transfer,group.version))
    throw new Error("Ordered part no longer owns this destination");
  return group;
}

// A handoff records ancestry, not permission to join any past selection.
// Only the current checkpoint's delegated part can coexist with its search.
function ownPart(db:Database, choices:AcquisitionParts|null, parent:JobRow,
  attempt:{id:string;state_json:string|null}, row:ReturnType<typeof reservedJobs>[number]) {
  if (!choices || parent.type !== bookJobs.acquire || parent.status !== "failed" ||
      attempt.id !== "discovery:"+parent.id || !attempt.state_json || row.kind !== bookJobs.download) return false;
  const child = db.query<ChoiceJob,[number,number,string,number|null]>(`
    SELECT j.id,j.type,j.book_id,j.release_id,j.payload_json FROM jobs j
    JOIN lifecycle_job_handoffs h ON h.job_id=j.id
    WHERE j.id=? AND h.previous_job_id=? AND h.item_id=? AND j.book_id=?
      AND j.acquisition_id='book:'||j.release_id`).get(row.jobId,parent.id,row.item,parent.book_id);
  if (!child) return false;
  const group = bookChoice(db,choices,child);
  if (!group || group.owner !== parent.id || group.id !== group.version) return false;
  const position = group.slots.findIndex(slot => slot.writer === child.id && slot.role === "delegate");
  return !!db.query(`SELECT 1 FROM book_offers b
    JOIN lifecycle_version_items v ON v.item_id=b.media_type||':'||b.book_id
    JOIN json_each(?, '$.'||b.media_type||'.approved.submitted') s
    WHERE b.id=? AND v.version_id=? AND v.item_id=?
      AND s.value ->> '$.releaseId'=b.id AND s.value ->> '$.cache.infoHash'=b.info_hash
      AND s.value ->> '$.part'=? AND s.value ->> '$.key'=?`)
    .get(attempt.state_json,child.release_id,group.version,row.item,position,group.slots[position]!.offer);
}

// A request-backed search checks reserved membership before starting a format.
// Never surrender a saved selection or an unresolved registration to a different writer.
function canYieldFormat(db:Database, store:AttemptStore, choices:AcquisitionParts|null, parent:JobRow,
  attempt:{id:string;state_json:string|null}, items:readonly string[], row:ReturnType<typeof reservedJobs>[number]) {
  if (parent.type !== bookJobs.acquire || parent.status !== "failed" || attempt.id !== "discovery:"+parent.id ||
      !attempt.state_json || row.kind !== bookJobs.download || store.authority(attempt.id) !== "request") return false;
  const state = z.record(z.string(),z.unknown()).parse(JSON.parse(attempt.state_json));
  const format = bookFormats.find(media => media+":"+parent.book_id === row.item);
  if (!format || state.v !== 1 || state.book !== parent.book_id || state[format] !== undefined ||
      !bookFormats.some(media => {
        const plan = state[media];
        return items.includes(media+":"+parent.book_id) && typeof plan === "object" && plan !== null && "adding" in plan;
      })) return false;
  const writer = db.query<ChoiceJob & {hash:string},[number,string,number|null,string]>(`
    SELECT j.id,j.type,j.book_id,j.release_id,j.payload_json,b.info_hash AS hash
    FROM jobs j JOIN book_offers b ON b.id=j.release_id AND b.book_id=j.book_id
    JOIN lifecycle_acquisition_releases r ON r.acquisition_id=j.acquisition_id AND r.release_id='book:'||b.id
    JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=j.acquisition_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.native_id=b.info_hash
    WHERE j.id=? AND j.acquisition_id=? AND j.acquisition_id=r.release_id AND j.book_id=? AND b.media_type=?`)
    .get(row.jobId,row.attempt,parent.book_id,format);
  if (!writer || bookTransferIntent.parse(JSON.parse(writer.payload_json ?? "{}")).infoHash !== writer.hash ||
      store.authority(row.attempt) === "unknown") return false;
  bookChoice(db,choices,writer);
  return true;
}

export function retryReservation(db: Database, job: JobRow, choices:AcquisitionParts|null, at: string) {
  if (!usesLifecycle(db)) return;
  const jobId = job.id;
  const siblings = bookChoice(db,choices,job)?.slots;
  const attempt = db.query<{id:string;reason:string;phase:string|null;status:string;state_json:string|null},[number]>(`
    SELECT a.id,a.reason,a.phase,a.status,o.state_json FROM jobs j
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN job_executions e ON e.job_id=j.id JOIN operations o ON o.id=e.run_id
    WHERE j.id=?`).get(jobId);
  if (!attempt) return;
  const store = new AttemptStore(db);
  const search = attempt.reason === "discovery" || attempt.reason === "specific-discovery";
  // Failed jobs resume their checkpoint. Cancelled jobs start a new generation.
  if (search && !attempt.state_json) {
    const job = db.query<Pick<Search,"id"|"book_id"|"payload_json">,[number]>(
      "SELECT id,book_id,payload_json FROM jobs WHERE id=?").get(jobId)!;
    store.reserve(attempt.id,reservation(job).itemIds);
  }
  const items = db.query<{item_id:string},[string]>(`
    SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1`).all(attempt.id);
  const itemIds = items.map(row => row.item_id);
  const competing = reservedJobs(db,itemIds).filter(row => row.live && row.jobId !== jobId);
  if (!search) {
    // Sharing an item does not imply that two releases belong together.
    if (competing.some(row => row.attempt === attempt.id || (!specificTransfer(db,jobId) && !specificJob(db,row) &&
        !siblings?.some(slot => slot.writer === row.jobId))))
      throw new Error("Another job already owns this item");
    if (attempt.phase === "failed" && attempt.status === "finished") store.reopen(attempt.id,at);
    return;
  }
  if (attempt.reason === "discovery") {
    const released = new Set<string>();
    for (const row of competing) {
      if (specificJob(db,row) || ownPart(db,choices,job,attempt,row)) continue;
      if (!canYieldFormat(db,store,choices,job,attempt,itemIds,row)) throw new Error("Another job already owns this item");
      released.add(row.item);
    }
    if (released.size) store.handoff(attempt.id,[...released]);
  }
  if (attempt.status !== "open") store.reopen(attempt.id,at);
}

function specificTransfer(db: Database, jobId: number) {
  const job = db.query<{payload_json:string|null},[number]>("SELECT payload_json FROM jobs WHERE id=?").get(jobId)!;
  return specificAttachment(attachment.parse(JSON.parse(job.payload_json ?? "{}")));
}

function specificJob(db: Database, row: {kind:string;reason:string;jobId:number}) {
  return row.kind === bookJobs.acquire ? row.reason === "specific-discovery" : specificTransfer(db,row.jobId);
}

export function bookWriters(db: Database, bookId:number, formats:readonly BookFormat[]) {
  if (!usesLifecycle(db)) {
    // Before conversion there is no reservation proof for an automatic
    // restart. Do not create a competing search over an unresolved add.
    const failed = db.query<{id:number; checkpoint:string},[number]>(`
      SELECT j.id,o.state_json AS checkpoint FROM jobs j
      JOIN job_executions e ON e.job_id=j.id JOIN operations o ON o.id=e.run_id
      WHERE j.type='acquire' AND j.book_id=? AND o.status='failed' AND o.state_json IS NOT NULL`).all(bookId);
    const held = failed.flatMap(row => {
      const items = formats.filter(format => hasPendingBookAdd(row.checkpoint,[format]));
      return items.length ? [{ job:row.id,items,specific:false,writer:null }] : [];
    });
    return held.length ? held : null;
  }
  const keys = new Map(formats.map(format => [format + ":" + bookId,format]));
  const jobs = reservedJobs(db,[...keys.keys()]);
  return jobs.flatMap(row => {
    const {kind} = row;
    if (kind !== bookJobs.acquire && kind !== bookJobs.download && kind !== bookJobs.import) return [];
    const writer = row.live ? {id:row.jobId,state:"live" as const,outstanding:false}
      : reservationWriter(db,row.jobId,row.attempt,{ pending:kind === bookJobs.acquire ? hasPendingBookAdd : undefined });
    if (!row.live && (writer.state !== "failed" || !writer.outstanding)) return [];
    return [{job:row.jobId,items:[keys.get(row.item)!],specific:specificJob(db,row),writer}];
  });
}
