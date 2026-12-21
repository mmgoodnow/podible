import { z } from "zod";
import { bookQualityAssessmentSchema } from "@podible/books/quality";

import type { MediaType } from "../app-types";

export const bookManualSelectionKey = (bookId: number, media: MediaType) => `book-quality-manual:${bookId}:${media}`;
export function bookAutomaticUpgradeAllowed(repo: { getJsonState(key: string): unknown }, bookId: number, media: MediaType): boolean {
  return repo.getJsonState(bookManualSelectionKey(bookId, media)) === null;
}

export const repairSchema = z.object({
  bookId: z.number().int().positive(), media: z.enum(["audio", "ebook"]),
  candidateId: z.number().int().positive(), parts: z.number().int().positive(),
  reviewJobId: z.number().int().positive(), manualStamp: z.string(),
  incumbent:z.int().positive().nullable().optional(),
  reported: z.object({releaseId:z.number().int().positive(),nativeId:z.string().min(1),clientId:z.string().min(1).nullable()}).optional(),
  status: z.enum(["staged", "active", "retained"]), reason: z.string().nullable(),
});

export const baselineSchema = z.object({ id: z.number().int().positive(), fingerprint: z.string(), facts: z.unknown() });
export const selection = z.object({
  jobId: z.number().int().positive(),
  offers: z.array(z.string().regex(/^[a-f0-9]{64}$/)).min(2),
});
const publication = z.object({
  version: z.literal(1), bookId: z.number().int().positive(), media: z.enum(["audio", "ebook"]),
  candidateId: z.number().int().positive(), parts: z.number().int().positive(),
  status: z.enum(["staged", "active", "retained"]), reason: z.string().nullable(),
});
export const intentSchema = z.union([
  publication.extend({ baseline: baselineSchema, preflight: bookQualityAssessmentSchema, assessment: bookQualityAssessmentSchema.nullable() }),
  publication.extend({ baseline: z.null(), preflight: z.null(), assessment: z.null(),
    manual: z.literal(true).optional(), selection: selection.optional() }).refine(intent => !intent.selection || intent.selection.offers.length === intent.parts),
]);
export type BookUpgradeBaseline = z.infer<typeof baselineSchema>;
