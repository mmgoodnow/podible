import { z } from "zod";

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
