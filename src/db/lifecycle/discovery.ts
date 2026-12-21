import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import { sourceOrigin } from "@podible/lifecycle/contributions";
import { AttemptStore, reservationManifest } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { bookFormats } from "@podible/application/formats";
import { bookSearchOptions, bookTransferIntent, directedSearch } from "@podible/application/book-search";
import { bookDownloads } from "./book-attempts";
import type { AcquisitionParts } from "./parts";
import type { JobRow } from "../../app-types";

const attachment = bookTransferIntent.pick({audioEditionRequestId:true,repairReviewJobId:true});
const request = bookSearchOptions.extend({
  ...attachment.shape,
  media: z.array(z.enum(bookFormats)).optional(),
  fixedSelection: z.string().min(1).optional(),
  audioEdition: z.unknown().optional(),
  feedCandidateIds: z.unknown().optional(),
  considerUpgrade: z.boolean().optional(),
});
type Search = { id:number; book_id:number; payload_json:string|null; created_at:string };

function specificAttachment(input: z.infer<typeof attachment>) {
  return input.audioEditionRequestId !== undefined || input.repairReviewJobId !== undefined;
}

export function bookScope(payload: string|null) {
  const input = request.parse(JSON.parse(payload ?? "{}"));
  return {
    media: input.media?.length ? [...new Set(input.media)] : bookFormats,
    action: input.repairReviewJobId !== undefined || input.priorFailure ? "recovery" as const
      : input.considerUpgrade ? "upgrade" as const : "initial" as const,
    // A manually selected copy fulfills the ordinary format. A limited
    // search, repair or requested performance cannot promise that.
    specific: (!input.fixedSelection && directedSearch(input)) || specificAttachment(input) || input.audioEdition !== undefined ||
      input.feedCandidateIds !== undefined,
    independent: input.oneShot === true || specificAttachment(input) || input.audioEdition !== undefined,
  };
}

export function reservation(job: Pick<Search, "id" | "book_id" | "payload_json">) {
  const { media, action, specific, independent } = bookScope(job.payload_json);
  return {
    id: "discovery:" + job.id,
    legacy: { reason:specific ? "specific-discovery" : "discovery", action },
    authority: independent ? "independent" as const : "request" as const,
    itemIds: media.map(format => format + ":" + job.book_id),
  };
}

export function assertDiscovery(db: Database, job: Search, settling = false) {
  const { id, itemIds, legacy } = reservation(job);
  const rows = typedAll(db, sql<{item_id:string;reserved:number;format:string}>`
    SELECT m.item_id,m.reserved,i.format FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id JOIN lifecycle_items i ON i.id=m.item_id
    WHERE j.id=${job.id} AND a.id=${id} AND a.reason IN ('initial','upgrade','recovery',${legacy.reason})
      AND (a.status='open' OR ${Number(settling)}=1)
      AND a.reservation_manifest=${sql.raw(reservationManifest)}`);
  if (rows.length !== itemIds.length || rows.some(row => !itemIds.includes(row.item_id) || row.item_id !== row.format+":"+job.book_id))
    throw new Error("Book search no longer matches its reservation");
  const reserved = rows.filter(row=>row.reserved);
  if (reserved.length > 1) throw Error("Ambiguous book acquisition");
  return reserved.length ? z.enum(bookFormats).parse(reserved[0]!.format) : undefined;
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
    const submitted = state.selection?.approved?.submitted;
    return Array.isArray(submitted) && submitted.some(part =>
      part?.releaseId === row.release_id && part.cache?.infoHash === row.info_hash);
  };
}

export function outstandingSource(db:Database, job:number, book:number|null, raw:string|null) {
  return !!raw && bookDownloads(db,job).some(selectedSources(raw,book));
}

// A cancelled discovery can have a committed prefix even while the next
// add is uncertain. Retain the registrations, but release unfinished slots.
export function cancelSources(db:Database, writer:number, at:string) {
  const attempts = new AttemptStore(db);
  for (const row of bookDownloads(db,writer)) {
    if (!row.current || !["snatched","downloading","downloaded"].includes(row.release_status)) continue;
    const id = "book:"+row.release_id;
    if (typedGet(db, dbSql.selectFrom("assets").select("id").where("source_release_id", "=", row.release_id))) continue;
    const source = sourceOrigin(db,id);
    if (!row.registration_id || source.authority === "unknown")
      throw new Error("Missing book transfer authorization");
    attempts.sourceProgress(id,"cancelled",null,at);
  }
}

// Only a pinned inspection can resume a previously selected source.
export function restoreInspection(db:Database,job:Pick<JobRow,"id"|"book_id"|"release_id"|"type"|"payload_json"|"status">,choices:AcquisitionParts,checkpoint:string|null,at:string) {
  const rows = bookDownloads(db,job.id);
  for (const part of attachedSources(checkpoint,job.book_id)) {
    const row = rows.find(row => row.current && row.part === part.part && row.release_id === part.release &&
      row.info_hash === part.hash && row.registration_id === part.registration);
    if (!row || choices.source(job,part.release)?.part !== part.part ||
        (row.release_status === "cancelled" && job.status !== "cancelled"))
      throw new Error("Book inspection source changed");
    new AttemptStore(db).retrySource("book:"+part.release,at);
  }
}
