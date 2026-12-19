import { z } from "zod";
import { bookQualityAssessmentSchema } from "@podible/books/quality";
import { registrationCacheRef } from "../db/registration-cache";
import { fingerprint, rankings, rankingId } from "./ranking";
import { releaseOfferFromResult } from "./release-offer";
import type { TorznabResult } from "./indexer-gateway";

const part = z.object({
  mediaType: z.enum(["audio","ebook"]), title: z.string(), provider: z.string(),
  url: z.string(), guid: z.string().nullable(), infoHash: z.string().nullable(),
  sizeBytes: z.number().nullable(), seeders: z.number().nullable(), leechers: z.number().nullable(),
  raw: z.record(z.string(), z.json()),
});
export const reviewedBooks = z.object({
  partIds: z.array(z.array(z.number().int().positive())).nullable(),
  decision: z.object({
    mode: z.enum(["deterministic","agent"]), trigger: z.enum(["none","forced","prior_failure","low_confidence"]),
    confidence: z.number(), reason: z.string(), error: z.string().nullable(),
    selections: z.array(z.object({
      manifestation: z.object({ label: z.string().nullable(), editionNote: z.string().nullable(), language: z.string().nullable() }),
      parts: z.array(part).min(1), matchingCopies: z.array(z.array(part)).optional(),
    })),
  }),
});

const decision = reviewedBooks.shape.decision;
const entry = z.strictObject({
  selection:decision.shape.selections.element, ids:z.number().int().positive().array().nullable(),
});
// A rejected edition is not a veto of a part shared with a different edition.
export function editionIdentity(parts: TorznabResult[]) {
  const offers = parts.map(releaseOfferFromResult);
  if (offers.length === 1) return {offers,key:offers[0]!.key,hash:offers[0]!.infoHash ?? undefined};
  return {offers,key:"group:"+fingerprint(offers.map(o => o.infoHash?.toLowerCase() ?? o.key))};
}

export const bookRankings = rankings(entry,z.strictObject({
  review:decision.omit({selections:true}), backup:z.boolean(),
}),({selection,ids}) => {
  if (ids && ids.length !== selection.parts.length) throw new Error("Mismatched book ranking");
  return [editionIdentity(selection.parts)];
});

export const offer = reviewedBooks.extend({
  ranking: z.strictObject({
    rules: z.string().length(64), backup: z.boolean(),
    first:z.number().int().nonnegative().optional(),
  }),
  adding: z.strictObject({
    part:z.number().int().nonnegative(), key:z.string().min(1), cache:registrationCacheRef,
    clientId:z.string().min(1), rootToken:z.string().min(1), rootPath:z.string().min(1),
    baseline:z.string().length(64),
    admissionFormat: z.enum(["audio","ebook"]).optional(),
  }).optional(),
  approved: z.strictObject({
    position: z.number().int().nonnegative(),
    assessment: bookQualityAssessmentSchema.nullable(),
    submitted: z.array(z.strictObject({
      part: z.number().int().nonnegative(), key: z.string().min(1),
      releaseId: z.number().int().positive(), cache: registrationCacheRef,
    })).optional(),
  }).optional(),
});
export const pinned = offer.omit({ranking:true,decision:true,partIds:true}).extend({rankingId}).strict();
const inspectionBinding = z.strictObject({
  clientId: z.string(), rootId: z.string(), rootPath: z.string(), rootToken: z.string(), relativePath: z.string(),
}).nullable();

export const attached = z.strictObject({
  key:z.string().min(1), position:z.int().nonnegative(),
  parts:z.array(z.strictObject({v:z.literal(2),release:z.int().positive(),hash:z.string(),
    binding:inspectionBinding,part:z.int().nonnegative(),registration:z.int().positive()})).min(1),
});
export const selection = z.object({ v: z.literal(1), book: z.number().int().positive(),
  attached: attached.optional(), completed: z.literal(true).optional(),
  selection: pinned.optional() }).strict();
