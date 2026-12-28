import { z } from "zod";
import { importClaims } from "@podible/video/import";

export const movieImportPlan = z.object({
  fileIndex: z.number().int().nonnegative().nullable(),
  facts: importClaims,
  reason: z.string().min(1).max(2000),
});
