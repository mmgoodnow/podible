import { z } from "zod";
import { releaseOfferSchema } from "../media/release-offer";

const id = z.number().int().positive();
export const publicationIntent = z.object({
  v: z.literal(1), jobId: id, acquisitionId: id, targetId: id,
  versionId: id, downloadId: id, offerKey: z.string().min(1),
  attempt: z.number().int().nonnegative(), configuration: z.string().length(64),
  revision: z.number().int().nonnegative(),
}).strict();

// Keep results out of the next selection's input. The decision also holds
// diagnostic fields owned by inspection, not by the provider search.
const intake = z.object({
  manualOffer: releaseOfferSchema.optional(),
  feedOffers: z.array(releaseOfferSchema).optional(),
  publication: publicationIntent.optional(),
}).refine(row => !(row.manualOffer && row.feedOffers));
const outcome = z.object({
  selection: z.object({ offerKey: z.string().nullable().optional(), reason: z.string().optional() }).optional(),
  importDecision: z.object({ reason: z.string().optional() }).optional(),
});

export function readMovieIntake(json: string | null) {
  if (json === null) return null;
  const row = intake.safeParse(JSON.parse(json));
  if (!row.success) throw new Error("Invalid movie acquisition evidence");
  return row.data;
}

export function movieOutcome(json: string | null | undefined) {
  if (!json) return null;
  try { return outcome.parse(JSON.parse(json)); }
  catch { return null; }
}
