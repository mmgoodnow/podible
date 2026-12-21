import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { positiveIntSchema } from "./schemas";
import { tvShadowCaseSchema, tvShadowStatusSchema } from "../tv/shadow-types";

const caseParams = z.object({ caseId: positiveIntSchema }).strict();
const emptyParamsSchema = z.object({}).strict();
export const tvShadowRouter = defineRouter({
  status: defineMethod({
    auth: "admin", readOnly: true, summary: "Read TV audit configuration and last observation execution, without credentials.",
    paramsSchema: emptyParamsSchema, resultSchema: tvShadowStatusSchema,
  }),
  list: defineMethod({
    auth: "admin", readOnly: true, summary: "List immutable independent TV audit cases.",
    paramsSchema: z.object({ cursor: positiveIntSchema.optional(), limit: z.number().int().min(1).max(100).default(25), includeHistory: z.boolean().default(false) }).strict(),
    resultSchema: z.object({ items: z.array(tvShadowCaseSchema), nextCursor: positiveIntSchema.nullable() }),
  }),
  get: defineMethod({
    auth: "admin", readOnly: true, summary: "Read TV evidence, episode mapping and independent probe-derived quality.",
    paramsSchema: caseParams, resultSchema: z.object({ case: tvShadowCaseSchema }),
  }),
  sync: defineMethod({
    auth: "admin", summary: "Queue GET-only Sonarr observation and read-only TV evidence capture.",
    paramsSchema: emptyParamsSchema, resultSchema: z.object({ jobId: positiveIntSchema }),
  }),
  retry: defineMethod({
    auth: "admin", summary: "Retry a failed TV audit without modifying upstream media.",
    paramsSchema: caseParams, resultSchema: z.object({ jobId: positiveIntSchema }),
  }),
});
