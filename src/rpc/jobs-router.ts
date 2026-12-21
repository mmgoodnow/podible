import { z } from "zod";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { emptyParamsSchema, jobRowSchema, jobTypeSchema, limitSchema, positiveIntSchema } from "./schemas";
import { jobResult } from "./job-schemas";

const jobParams = emptyParamsSchema.extend({ jobId: positiveIntSchema });

export const jobsRouter = defineRouter({
  list: defineMethod(adminQuery, "List recent jobs (optionally filtered by type).",
    emptyParamsSchema.extend({
      limit: limitSchema.optional(),
      type: z.preprocess((value) => {
        if (value === undefined || value === null || value === "") return undefined;
        return value;
      }, jobTypeSchema.optional()),
    }),
    z.object({
      jobs: z.array(jobRowSchema),
    })
  ),

  get: defineMethod(adminQuery, "Get one job row.", jobParams, jobResult),
  retry: defineMethod(adminMutation, "Retry a failed/cancelled job.", jobParams, jobResult),
});
