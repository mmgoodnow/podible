import { z } from "zod";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { emptyParamsSchema } from "./schemas";
import { syncReceipt, syncStatus } from "./job-schemas";
import { movieRequestViewSchema } from "../movies/contracts";
import { dualWritePayloadSchema } from "../movies/dual-write";

export const movieDualWriteRouter = defineRouter({
  status: defineMethod(adminQuery, "Inspect the independent Seerr acquisition feed without credentials.",
    emptyParamsSchema,
    z.object({
      url: z.string(),
      keyConfigured: z.boolean(),
      pollIntervalMinutes: z.number(),
      baselineId: z.number().nullable(),
      activatedAt: z.string().nullable(),
      plexSectionId: z.string(),
      lastSync: syncStatus.nullable(),
    })
  ),
  list: defineMethod(adminQuery, "Read actual independent acquisitions and their request origin/progress.",
    z.object({
      limit: z.number().int().min(1).max(100).default(50),
    }),
    z.object({
      items: z.array(
        z.object({
          externalRequestId: z.number(),
          requester: z.string(),
          createdAt: z.string(),
          request: movieRequestViewSchema,
        }),
      ),
    })
  ),
  sync: defineMethod(adminMutation, "Consume new approved Seerr requests; first activation records a no-backfill baseline.",
    emptyParamsSchema, syncReceipt),
  backfill: defineMethod(adminMutation,
    "Explicitly backfill at most five approved movie request IDs into independent acquisition.",
    dualWritePayloadSchema.required(), syncReceipt),
});
