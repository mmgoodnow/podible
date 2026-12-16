import { z } from "zod";

export const verificationStage = "verify-publication";
const checkpoint = z.strictObject({
  source: z.string(), identity: z.json(),
  window: z.strictObject({
    interval: z.int().positive(), deadline: z.int().nonnegative(), scanAt: z.int().nonnegative(),
  }).nullable(),
});

// Existing waits predate the inventory proof. Upgrade on the next check,
// never interpret a damaged sealed checkpoint as an older wait.
export const publicationCursor = z.discriminatedUnion("v", [
  checkpoint.extend({v:z.literal(1)}),
  checkpoint.extend({v:z.literal(2),seal:z.string().regex(/^[a-f0-9]{64}$/)}),
]);
