import { z } from "zod";
import { bookFormats } from "./formats";

export const bookTransferIntent = z.object({
  fixedSelection: z.boolean().optional(),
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

// Reservation and startup read intent only. Execution also validates the selected edition and feed entries.
export const bookDiscovery = bookSearchOptions.extend({
  ...bookTransferIntent.pick({audioEditionRequestId:true, repairReviewJobId:true}).shape,
  bookId: z.unknown().optional(),
  media: z.array(z.enum(bookFormats)).optional(),
  fixedSelection: z.string().min(1).optional(),
  audioEdition: z.unknown().optional(),
  feedCandidateIds: z.unknown().optional(),
  considerUpgrade: z.boolean().optional(),
});

// Operator overrides and recovery searches have different success criteria.
export function directedSearch(options: AutoAcquireOptions) {
  return Boolean(options.oneShot || options.forceAgent || options.priorFailure || options.requireResult || options.notifyOnFailure ||
    options.failureContext || options.rejectedUrls?.length || options.rejectedGuids?.length || options.rejectedInfoHashes?.length);
}
