import { z } from "zod";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { emptyParamsSchema, positiveIntSchema } from "./schemas";
import { syncReceipt, syncStatus } from "./job-schemas";
import { shadowCaseSchema, shadowReviewSchema } from "../movies/shadow-types";

const caseParams = z.object({ caseId: positiveIntSchema });
const caseResult = z.object({ case: shadowCaseSchema });
export const movieShadowRouter = defineRouter({
  status: defineMethod(adminQuery, "Read shadow configuration and latest sync; never returns API keys.",
    emptyParamsSchema,
    z.object({
      enabled: z.boolean(),
      radarrUrl: z.string(),
      keyConfigured: z.boolean(),
      pollIntervalMinutes: z.number(),
      lookbackDays: z.number(),
      maxCasesPerSync: z.number(),
      pathMappings: z.array(
        z.object({ remoteRoot: z.string(), localRoot: z.string() }),
      ),
      lastSync: syncStatus.extend({ createdAt: z.string() }).nullable(),
    })
  ),
  list: defineMethod(adminQuery, "List independent Radarr import audit cases.",
    z.object({
      cursor: positiveIntSchema.optional(),
      limit: z.number().int().min(1).max(100).default(50),
      includeHistory: z.boolean().default(false),
    }),
    z.object({
      items: z.array(shadowCaseSchema),
      nextCursor: z.number().nullable(),
    })
  ),
  get: defineMethod(adminQuery, "Read shadow evidence, independent decision and human review.",
    caseParams, caseResult),
  sync: defineMethod(adminMutation, "Queue a read-only Radarr observation pass.",
    emptyParamsSchema, syncReceipt),
  retry: defineMethod(adminMutation, "Retry failed shadow execution without changing external media.",
    caseParams, syncReceipt),
  review: defineMethod(adminMutation, "Record a human verdict on a shadow case.",
    caseParams.extend({
      verdict: shadowReviewSchema.shape.verdict,
      notes: z.string().max(4000),
    }),
    caseResult
  ),
});
