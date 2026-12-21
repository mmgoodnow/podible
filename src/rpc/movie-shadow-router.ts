import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { emptyParamsSchema, positiveIntSchema } from "./schemas";
import { shadowCaseSchema, shadowReviewSchema } from "../movies/shadow-types";

const caseParams = z.object({ caseId: positiveIntSchema });
export const movieShadowRouter = defineRouter({
  status: defineMethod({
    auth: "admin",
    readOnly: true,
    summary:
      "Read shadow configuration and latest sync; never returns API keys.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      enabled: z.boolean(),
      radarrUrl: z.string(),
      keyConfigured: z.boolean(),
      pollIntervalMinutes: z.number(),
      lookbackDays: z.number(),
      maxCasesPerSync: z.number(),
      pathMappings: z.array(
        z.object({ remoteRoot: z.string(), localRoot: z.string() }),
      ),
      lastSync: z
        .object({
          jobId: z.number(),
          status: z.string(),
          error: z.string().nullable(),
          createdAt: z.string(),
        })
        .nullable(),
    }),
  }),
  list: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "List independent Radarr import audit cases.",
    paramsSchema: z.object({
      cursor: positiveIntSchema.optional(),
      limit: z.number().int().min(1).max(100).default(50),
      includeHistory: z.boolean().default(false),
    }),
    resultSchema: z.object({
      items: z.array(shadowCaseSchema),
      nextCursor: z.number().nullable(),
    }),
  }),
  get: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Read shadow evidence, independent decision and human review.",
    paramsSchema: caseParams,
    resultSchema: z.object({ case: shadowCaseSchema }),
  }),
  sync: defineMethod({
    auth: "admin",
    summary: "Queue a read-only Radarr observation pass.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({ jobId: z.number() }),
  }),
  retry: defineMethod({
    auth: "admin",
    summary: "Retry failed shadow execution without changing external media.",
    paramsSchema: caseParams,
    resultSchema: z.object({ jobId: z.number() }),
  }),
  review: defineMethod({
    auth: "admin",
    summary: "Record a human verdict on a shadow case.",
    paramsSchema: caseParams.extend({
      verdict: shadowReviewSchema.shape.verdict,
      notes: z.string().max(4000),
    }),
    resultSchema: z.object({ case: shadowCaseSchema }),
  }),
});
