import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { emptyParamsSchema } from "./schemas";
import { movieRequestViewSchema } from "../movies/contracts";
import { dualWritePayloadSchema } from "../movies/dual-write";

export const movieDualWriteRouter = defineRouter({
  status: defineMethod({
    auth: "admin",
    readOnly: true,
    summary:
      "Inspect the independent Seerr acquisition feed without credentials.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      url: z.string(),
      keyConfigured: z.boolean(),
      pollIntervalMinutes: z.number(),
      baselineId: z.number().nullable(),
      activatedAt: z.string().nullable(),
      plexSectionId: z.string(),
      lastSync: z
        .object({
          jobId: z.number(),
          status: z.string(),
          error: z.string().nullable(),
        })
        .nullable(),
    }),
  }),
  list: defineMethod({
    auth: "admin",
    readOnly: true,
    summary:
      "Read actual independent acquisitions and their request origin/progress.",
    paramsSchema: z.object({
      limit: z.number().int().min(1).max(100).default(50),
    }),
    resultSchema: z.object({
      items: z.array(
        z.object({
          externalRequestId: z.number(),
          requester: z.string(),
          createdAt: z.string(),
          request: movieRequestViewSchema,
        }),
      ),
    }),
  }),
  sync: defineMethod({
    auth: "admin",
    summary:
      "Consume new approved Seerr requests; first activation records a no-backfill baseline.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({ jobId: z.number() }),
  }),
  backfill: defineMethod({
    auth: "admin",
    summary:
      "Explicitly backfill at most five approved movie request IDs into independent acquisition.",
    paramsSchema: dualWritePayloadSchema.required(),
    resultSchema: z.object({ jobId: z.number() }),
  }),
});
