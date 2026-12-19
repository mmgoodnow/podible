import { z } from "zod";
import { bookFormats, type BookFormat } from "./formats";
import { rankingId } from "./ranking";

// Each format can independently own an uncertain add. Only the original
// worker may validate and settle it, even if its retry limit was reached.
export function hasPendingBookAdd(stateJson: string | null, formats: readonly BookFormat[] = bookFormats): boolean {
  if (stateJson === null) return false;
  const state = z.record(z.string(), z.unknown()).parse(JSON.parse(stateJson));
  return formats.some(format => {
    const plan = state[format];
    return typeof plan === "object" && plan !== null && "adding" in plan;
  });
}

export const bookTransferIntent = z.object({
  fixedSelection: z.boolean().optional(),
  remainingChoices: rankingId.optional(),
  requiresDemand: z.boolean().optional(),
  manifestationId: z.number().int().positive().nullish(),
  sequenceInManifestation: z.number().int().nonnegative().nullish(),
  infoHash: z.string().optional(),
  audioEditionRequestId: z.number().optional(),
  repairReviewJobId: z.number().optional(),
});

export const bookSearchOptions = z.object({
  oneShot: z.boolean().optional(),
  forceAgent: z.boolean().optional(),
  priorFailure: z.boolean().optional(),
  requireResult: z.boolean().optional(),
  notifyOnFailure: z.boolean().optional(),
  failureContext: z.string().nullish(),
  rejectedUrls: z.array(z.string()).optional(),
  rejectedGuids: z.array(z.string()).optional(),
  rejectedInfoHashes: z.array(z.string()).optional(),
});

export type AutoAcquireOptions = z.infer<typeof bookSearchOptions>;

// Operator overrides and recovery searches have different success criteria.
export function directedSearch(options: AutoAcquireOptions) {
  return Boolean(options.oneShot || options.forceAgent || options.priorFailure || options.requireResult || options.notifyOnFailure ||
    options.failureContext || options.rejectedUrls?.length || options.rejectedGuids?.length || options.rejectedInfoHashes?.length);
}
