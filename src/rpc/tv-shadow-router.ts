import { z } from "zod";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { jobIdResultSchema, positiveIntSchema } from "./schemas";
import { tvShadowCaseSchema, tvShadowStatusSchema } from "../tv/shadow-types";

const caseParams = z.object({ caseId: positiveIntSchema }).strict();
const emptyParamsSchema = z.object({}).strict();
export const tvShadowRouter = defineRouter({
  status: defineMethod(adminQuery, "Read TV audit configuration and last observation execution, without credentials.",
    emptyParamsSchema, tvShadowStatusSchema),
  list: defineMethod(adminQuery, "List immutable independent TV audit cases.",
    z.strictObject({
      cursor: positiveIntSchema.optional(),
      limit: z.number().int().min(1).max(100).default(25),
      includeHistory: z.boolean().default(false),
    }),
    z.object({ items: z.array(tvShadowCaseSchema), nextCursor: positiveIntSchema.nullable() })
  ),
  get: defineMethod(adminQuery, "Read TV evidence, episode mapping and independent probe-derived quality.",
    caseParams, z.object({ case: tvShadowCaseSchema })),
  sync: defineMethod(adminMutation, "Queue GET-only Sonarr observation and read-only TV evidence capture.",
    emptyParamsSchema, jobIdResultSchema),
  retry: defineMethod(adminMutation, "Retry a failed TV audit without modifying upstream media.",
    caseParams, jobIdResultSchema),
});
