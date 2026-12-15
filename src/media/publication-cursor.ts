import { z } from "zod";

export const verificationStage = "verify-publication";
export const publicationCursor = z.strictObject({
  v: z.literal(1), source: z.string(), identity: z.json(),
  window: z.strictObject({
    interval: z.int().positive(), deadline: z.int().nonnegative(), scanAt: z.int().nonnegative(),
  }).nullable(),
});
