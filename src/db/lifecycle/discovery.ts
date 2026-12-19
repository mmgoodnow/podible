import { AttemptStore } from "@podible/lifecycle/store";
import { reservationAction } from "@podible/engine/demand";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookFormats, bookJobs, type BookFormat } from "../../media/formats";
import { bookSearchOptions, bookTransferIntent, directedSearch, hasPendingBookAdd } from "../../media/book-search";
import { validExecutionLink } from "../execution-link";
import { bookDownloads } from "./book-attempts";
import { linkJob, reservationWriter, reservedJobs } from "./job-links";
import type { AcquisitionParts } from "./parts";
import type { JobRow } from "../../app-types";

const attachment = bookTransferIntent.pick({audioEditionRequestId:true,repairReviewJobId:true});
const request = bookSearchOptions.extend({
  ...attachment.shape,
  media: z.array(z.enum(bookFormats)).optional(),
  fixedSelection: z.string().min(1).optional(),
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
    // A manually selected copy fulfills the ordinary format. A limited
    // search, repair or requested performance cannot promise that.
    specific: (!input.fixedSelection && directedSearch(input)) || specificAttachment(input) || input.audioEdition !== undefined ||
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

// Discovery owns the format; each source has its own transfer attempt.
export function linkDiscovery(db: Database, job: Search) {
  const attempt = reservation(job);
  new AttemptStore(db).start({ ...attempt, createdAt:job.created_at });
  linkJob(db,job.id,attempt.id);
}

export function assertDiscovery(db: Database, job: Search) {
  const { id, reason, itemIds } = reservation(job);
  const rows = db.query<{item_id:string},[number,string,string]>(`
    SELECT m.item_id FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id
    WHERE j.id=? AND a.id=? AND a.reason=? AND a.status='open'`).all(job.id,id,reason);
  if (rows.length !== itemIds.length || rows.some(row => !itemIds.includes(row.item_id)))
    throw new Error("Book search no longer matches its reservation");
}

// Only a completed format can leave the reservation while its sibling waits.
export function releaseHandedOff(db: Database, id: string, book: number, checkpoint: string) {
  const state = z.record(z.string(),z.unknown()).parse(JSON.parse(checkpoint));
  new AttemptStore(db).handoff(id,bookFormats.filter(format => state[format] === "queued")
    .map(format => format + ":" + book));
}

export function bookSelection(stage:string|null, raw:string|null):string|null {
  if (!raw || stage !== "observe-transfer") return raw;
  const { attachment } = z.object({attachment:z.json().optional()}).parse(JSON.parse(raw));
  return attachment == null ? null : JSON.stringify(attachment);
}

const sources = z.object({
  v:z.literal(1), book:z.int().positive(),
  attached:z.object({parts:z.array(z.object({
    release:z.int().positive(), part:z.int().nonnegative(), hash:z.string(), registration:z.int().positive(),
  })).min(1)}).optional(),
});

export function attachedSources(raw:string|null, book:number|null) {
  const state = raw && sources.safeParse(JSON.parse(raw)).data;
  if (!state || state.book !== book) return [];
  return state.attached?.parts ?? [];
}

const registrationOwners = `SELECT j.id AS writer,a.id AS attempt,o.state_json,o.stage,j.book_id
  FROM jobs j JOIN job_executions e ON e.job_id=j.id
  JOIN operations o ON o.id=e.run_id JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
  WHERE j.type='acquire' AND a.status='open' AND a.id='discovery:' || j.id
    AND ${validExecutionLink(false)}`;

type Owner = {writer:number; attempt:string; stage:string; state_json:string|null; book_id:number};

function pendingAdd(row:Owner) {
  const raw = bookSelection(row.stage,row.state_json);
  if (!raw || !hasPendingBookAdd(raw)) return false;
  const state = JSON.parse(raw);
  return state.v === 1 && state.book === row.book_id;
}

// Wake the exact discovery, never other jobs on the hash.
export function bookWithdrawalOwners(db: Database, bookId: number, attempt: string) {
  const failed = db.query<Owner,[number,string]>(`${registrationOwners}
    AND j.book_id=? AND a.id=? AND o.status='failed'`).all(bookId,attempt);
  return {
    observers: bookTransferObservers(db,bookId,attempt),
    failedAdds: failed.filter(pendingAdd).map(row => row.writer),
  };
}

export function bookTransferObservers(db: Database, bookId: number, attempt?: string) {
  return db.query<{id:number},[number,string|null]>(`
    SELECT j.id FROM jobs j JOIN job_executions e ON e.job_id=j.id JOIN operations o ON o.id=e.run_id
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id AND a.status='open' AND a.authority='request'
    WHERE j.book_id=?1 AND (?2 IS NULL OR j.acquisition_id=?2) AND o.status IN ('waiting','running')
      AND j.type='acquire' AND j.acquisition_id='discovery:' || j.id AND o.stage IN ('observe-transfer','inspect')
      AND ${validExecutionLink(false)}`).all(bookId,attempt ?? null).map(row => row.id);
}

// Withdrawal and the last failed daemon call can commit in either order.
// Never take a live lease away. The losing transaction hands the pin to
// observation, without resetting the budget of an already failing observer.
export function withdrawnAtFailure(db:Database, row:{id:string;kind:string;stage:string;state_json:string|null}) {
  if (row.kind !== bookJobs.acquire || row.stage === "settle-add") return;
  const owner = db.query<Owner,[string]>(`${registrationOwners} AND o.id=?`).get(row.id);
  if (owner && pendingAdd(owner) && reservationAction(new AttemptStore(db).reservation(owner.attempt)) === "cancel") return "settle-add";
}

// A rejected prefix may still have intact slots. Only the current selection
// can authorize joining it or resuming the discovery after failure.
export function selectedSources(raw:string|null, book:number|null) {
  const attached = attachedSources(raw,book);
  const state = raw && JSON.parse(raw);
  return (row:ReturnType<typeof bookDownloads>[number]) => {
    if (state?.v !== 1 || state.book !== book) return false;
    if (!row.current || !row.media_type || row.registration_id === null ||
        row.release_status === "cancelled" || row.release_status === "failed") return false;
    if (attached.length) return attached.some(part => part.release === row.release_id && part.part === row.part &&
      part.hash === row.info_hash && part.registration === row.registration_id);
    const submitted = state[row.media_type]?.approved?.submitted;
    return Array.isArray(submitted) && submitted.some(part =>
      part?.releaseId === row.release_id && part.cache?.infoHash === row.info_hash);
  };
}

function outstandingSource(db:Database, job:number, book:number|null, raw:string|null) {
  return !!raw && bookDownloads(db,job).some(selectedSources(raw,book));
}

// A cancelled discovery can have a committed prefix even while the next
// add is uncertain. Retain the registrations, but release unfinished slots.
function cancelSources(db:Database, writer:number, at:string) {
  const attempts = new AttemptStore(db);
  for (const row of bookDownloads(db,writer)) {
    if (!row.current || !["snatched","downloading","downloaded"].includes(row.release_status)) continue;
    const id = "book:"+row.release_id;
    if (db.query("SELECT 1 FROM assets WHERE source_release_id=?").get(row.release_id)) continue;
    if (!row.registration_id || attempts.authority(id) === "unknown")
      throw new Error("Missing book transfer authorization");
    attempts.finish(id,at,"cancelled");
  }
}

export function syncDiscovery(db: Database, runId: string, kind: string,
  change: { status?:string; updated_ms:number; state_json?:string|null; stage?:string }) {
  if (kind !== bookJobs.acquire) return;
  const link = db.query<{id:string;book_id:number;writer:number;stage:string;state_json:string|null},[string]>(`
    SELECT a.id,j.book_id,j.id AS writer,o.stage,o.state_json FROM job_executions e JOIN jobs j ON j.id=e.job_id
    JOIN operations o ON o.id=e.run_id
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    WHERE e.run_id=? AND a.reason IN ('discovery','specific-discovery')`).get(runId);
  if (!link) return;
  const at = new Date(change.updated_ms).toISOString();
  if (change.stage === "settle-add" && change.status === "ready") {
    cancelSources(db,link.writer,at);
    new AttemptStore(db).finish(link.id,at,"cancelled");
    return;
  }
  const checkpoint = bookSelection(link.stage,link.state_json);
  if (change.state_json && checkpoint) releaseHandedOff(db,link.id,link.book_id,checkpoint);
  const { status } = change;
  if (status === "failed" || status === "cancelled") {
    if (hasPendingBookAdd(checkpoint)) {
      if (status === "cancelled") throw new Error("Unsettled book registration");
      return;
    }
    if (status === "failed" && outstandingSource(db,link.writer,link.book_id,checkpoint)) return;
    if (status === "cancelled") cancelSources(db,link.writer,at);
  }
  if (status === "done" || status === "failed" || status === "cancelled")
    new AttemptStore(db).finish(link.id,at,status === "cancelled" ? "cancelled" : "finished");
}

export function retryReservation(db: Database, job: JobRow, choices:AcquisitionParts, at: string) {
  const jobId = job.id;
  const attempt = db.query<{id:string;reason:string;phase:string|null;status:string;state_json:string|null;stage:string},[number]>(`
    SELECT a.id,a.reason,a.phase,a.status,o.state_json,o.stage FROM jobs j
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN job_executions e ON e.job_id=j.id JOIN operations o ON o.id=e.run_id
    WHERE j.id=?`).get(jobId);
  if (!attempt || attempt.stage === "settle-add") return;
  if (job.type === bookJobs.acquire) attempt.state_json = bookSelection(attempt.stage,attempt.state_json);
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
    if (competing.some(row => row.attempt === attempt.id || (!specificTransfer(db,jobId) && !specificJob(db,row))))
      throw new Error("Another job already owns this item");
    if (attempt.phase === "failed" && attempt.status === "finished") store.reopen(attempt.id,at);
    return;
  }
  if (attempt.reason === "discovery" && competing.some(row => !specificJob(db,row)))
    throw new Error("Another job already owns this item");
  if (attempt.status !== "open") store.reopen(attempt.id,at);
  if (attempt.stage === "inspect") {
    const rows = bookDownloads(db,jobId);
    for (const part of attachedSources(attempt.state_json,job.book_id)) {
      const row = rows.find(row => row.current && row.part === part.part && row.release_id === part.release &&
        row.info_hash === part.hash && row.registration_id === part.registration);
      if (!row || choices.source(job,part.release)?.part !== part.part ||
          (row.release_status === "cancelled" && job.status !== "cancelled"))
        throw new Error("Book inspection source changed");
      const id = "book:"+part.release;
      if (row.release_status === "cancelled") store.reopen(id,at);
      if (row.release_status === "failed" && db.query(
        "SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND status='finished' AND phase='failed'").get(id))
        store.reopen(id,at);
    }
  }
}

function specificTransfer(db: Database, jobId: number) {
  return !!db.query("SELECT 1 FROM lifecycle_contributions WHERE job_id=? AND requested_by IS NOT NULL").get(jobId);
}

function specificJob(db: Database, row: {kind:string;reason:string;jobId:number}) {
  return row.kind === bookJobs.acquire ? row.reason === "specific-discovery" : specificTransfer(db,row.jobId);
}

export function bookWriters(db: Database, bookId:number, formats:readonly BookFormat[]) {
  const keys = new Map(formats.map(format => [format + ":" + bookId,format]));
  const jobs = reservedJobs(db,[...keys.keys()]);
  return jobs.flatMap(row => {
    const {kind} = row;
    if (kind !== bookJobs.acquire && kind !== bookJobs.import) return [];
    if (kind === bookJobs.acquire && row.status === "failed") {
      row.state_json = bookSelection(row.stage,row.state_json);
      if (outstandingSource(db,row.jobId,bookId,row.state_json)) row.effect = 1;
    }
    const writer = reservationWriter(db,row.jobId,row.attempt,row);
    if (!row.live && (writer.state !== "failed" || !writer.outstanding)) return [];
    return [{job:row.jobId,items:[keys.get(row.item)!],specific:specificJob(db,row),writer}];
  });
}
