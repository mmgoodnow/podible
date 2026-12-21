import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { downloadRpcViewSchema, emptyParamsSchema, positiveIntSchema } from "./schemas";
import { jobResult } from "./job-schemas";
import { z } from "zod";

const selector = emptyParamsSchema.extend({
  jobId: positiveIntSchema.optional(),
  contributionId: positiveIntSchema.optional(),
}).refine(input => input.jobId !== undefined || input.contributionId !== undefined);

export const downloadsRouter = defineRouter({
  list: defineMethod(adminQuery, "List download jobs with release status/progress.",
    emptyParamsSchema,
    z.object({
      downloads: z.array(downloadRpcViewSchema),
    })
  ),

  get: defineMethod(adminQuery, "Get one download job with live progress if active.",
    selector, downloadRpcViewSchema),

  retry: defineMethod(adminMutation, "Retry the current owner of a download contribution.",
    selector, jobResult),
});
