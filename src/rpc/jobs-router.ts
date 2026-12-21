import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { emptyParamsSchema, jobRowSchema, jobTypeSchema, limitSchema, positiveIntSchema } from "./schemas";

export const jobsRouter = defineRouter({
  list: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "List recent jobs (optionally filtered by type).",
    paramsSchema: emptyParamsSchema.extend({
      limit: limitSchema.optional(),
      type: z.preprocess((value) => {
        if (value === undefined || value === null || value === "") return undefined;
        return value;
      }, jobTypeSchema.optional()),
    }),
    resultSchema: z.object({
      jobs: z.array(jobRowSchema),
    }),
  }),

  get: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Get one job row.",
    paramsSchema: emptyParamsSchema.extend({
      jobId: positiveIntSchema,
    }),
    resultSchema: z.object({
      job: jobRowSchema,
    }),
  }),

  retry: defineMethod({
    auth: "admin",
    summary: "Retry a failed/cancelled job.",
    paramsSchema: emptyParamsSchema.extend({
      jobId: positiveIntSchema,
    }),
    resultSchema: z.object({
      job: jobRowSchema,
    }),
  }),
});
