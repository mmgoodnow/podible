import { fingerprint, type RankingStore } from "@podible/lifecycle/rankings";
import type { LibraryStore } from "../db/library-store";
import type { BookCatalog } from "../library/book-catalog";
import type { BookAssets } from "../library/book-assets";
import { z } from "zod";
import { bookFormats } from "@podible/application/formats";

export const queuedSelection = z.object({acquisitionId:z.string().min(1),idempotent:z.boolean(),parts:z.int().positive()});

const part = z.object({
  mediaType: z.enum(["audio","ebook"]), title: z.string(), provider: z.string(),
  url: z.string(), guid: z.string().nullable(), infoHash: z.string().nullable(),
  sizeBytes: z.number().nullable(), seeders: z.number().nullable(), leechers: z.number().nullable(),
  raw: z.record(z.string(), z.json()),
});
const bookCandidate = z.object({
  manifestation:z.object({label:z.string().nullable(),editionNote:z.string().nullable(),language:z.string().nullable()}),
  parts:z.array(part).min(1), matchingCopies:z.array(z.array(part)).optional(),
});

const selected = z.strictObject({
  acquisitionId:z.literal("manual-book"),
  bookId:z.int().positive(), mediaType:z.enum(bookFormats),
  manifestationId:z.int().positive().nullish(), sequenceInManifestation:z.int().nonnegative().nullish(),
  selectionNote:z.string().optional(),
  selection:bookCandidate,
});

export function queueBookSelection(repo: Pick<LibraryStore,"transaction"|"admit"> & {
  catalog:Pick<BookCatalog,"getBookRow">;
  assets:Pick<BookAssets,"getManifestation">;
  rankings:Pick<RankingStore,"save">;
}, input: {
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
    const allocation = repo.admit({kind:"book",bookId,formats:[mediaType],selection:{id:fixedSelection,parts}}).primary!;
    return {acquisitionId:allocation.acquisition.id,idempotent:allocation.shared,parts:parts.length};
  });
}

export function readBookSelection(repo: {rankings:Pick<RankingStore,"read">}, id:string, bookId:number, media:string) {
  const raw = repo.rankings.read(id);
  const plan = selected.parse(raw);
  if (fingerprint(raw) !== id || plan.bookId !== bookId || plan.mediaType !== media ||
      plan.selection.parts.some(p => p.mediaType !== media)) throw new Error("Book selection changed");
  return plan;
}
