import { z } from "zod";
import type { BooksRepo } from "../repo";
import { reviewedBooks } from "./book-ranking";
import { fingerprint } from "./ranking";
import { bookFormats } from "./formats";

export const queuedSelection = z.object({jobId:z.int().positive(),idempotent:z.boolean(),parts:z.int().positive()});

const selected = z.strictObject({
  acquisitionId:z.literal("manual-book"),
  bookId:z.int().positive(), mediaType:z.enum(bookFormats),
  manifestationId:z.int().positive().nullish(), sequenceInManifestation:z.int().nonnegative().nullish(),
  selectionNote:z.string().optional(),
  selection:reviewedBooks.shape.decision.shape.selections.element,
});

export function queueBookSelection(repo: BooksRepo, input: {
  bookId:number; mediaType:typeof bookFormats[number]; manifestationId?:number|null; sequenceInManifestation?:number|null;
  manifestation?:{label?:string|null; editionNote?:string|null; selectionNote?:string};
  parts: readonly {title:string;provider:string;mediaType:string;url:string;guid?:string|null;infoHash?:string|null;sizeBytes?:number|null}[];
}) {
  const {bookId,mediaType,manifestationId,sequenceInManifestation,manifestation,parts} = input;
  const plan = selected.parse({
    acquisitionId:"manual-book",bookId,mediaType,manifestationId,sequenceInManifestation,selectionNote:manifestation?.selectionNote,
    selection:{
      manifestation:{label:manifestation?.label?.trim() || null,editionNote:manifestation?.editionNote?.trim() || null,language:null},
      parts:parts.map(({title,provider,mediaType,url,guid,infoHash,sizeBytes}) => ({
        title,provider,mediaType,url,guid:guid ?? null,infoHash:infoHash ?? null,sizeBytes:sizeBytes ?? null,
        seeders:null,leechers:null,raw:{},
      })),
    },
  });
  return repo.transaction(() => {
    if (!repo.catalog.getBookRow(bookId) || parts.some(part => part.mediaType !== mediaType))
      throw new Error("Invalid book selection");
    const edition = manifestationId && repo.assets.getManifestation(manifestationId);
    if (manifestationId ? (!edition || edition.book_id !== bookId || edition.kind !== mediaType || parts.length !== 1) : sequenceInManifestation)
      throw new Error("Invalid book destination");
    const fixedSelection = repo.rankings.save(plan);
    const previous = repo.latestSelection(bookId,fixedSelection);
    if (previous && previous.status !== "failed" && previous.status !== "cancelled") {
      const active = repo.bookReleases.forBook(bookId).filter(r => r.media_type === mediaType && r.status !== "failed" && r.status !== "cancelled");
      if (previous.status !== "succeeded" || parts.every(p => active.some(r =>
        p.infoHash ? r.info_hash === p.infoHash.toLowerCase() : r.url === p.url)))
        return {jobId:previous.id,idempotent:true,parts:parts.length};
    }
    const job = repo.createJob({type:"acquire",bookId,payload:{bookId,media:[mediaType],oneShot:true,requireResult:true,fixedSelection}});
    return {jobId:job.id,idempotent:false,parts:parts.length};
  });
}

export function readBookSelection(repo:BooksRepo, id:string, bookId:number, media:string) {
  const raw = repo.rankings.read(id);
  const plan = selected.parse(raw);
  if (fingerprint(raw) !== id || plan.bookId !== bookId || plan.mediaType !== media ||
      plan.selection.parts.some(p => p.mediaType !== media)) throw new Error("Book selection changed");
  return plan;
}
