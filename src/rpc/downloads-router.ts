import { defineMethod, defineRouter } from "./framework";
import { downloadRpcViewSchema, emptyParamsSchema, jobRowSchema, positiveIntSchema } from "./schemas";
import { z } from "zod";

const selector = emptyParamsSchema.extend({
  jobId: positiveIntSchema.optional(),
  contributionId: positiveIntSchema.optional(),
}).refine(input => input.jobId !== undefined || input.contributionId !== undefined);

export const downloadsRouter = defineRouter({
  list: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "List download jobs with release status/progress.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      downloads: z.array(downloadRpcViewSchema),
    }),
  }),

  get: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Get one download job with live progress if active.",
    paramsSchema: selector,
    resultSchema: downloadRpcViewSchema,
  }),

  retry: defineMethod({
    auth: "admin",
    summary: "Retry the current owner of a download contribution.",
    paramsSchema: selector,
    resultSchema: z.object({
      job: jobRowSchema,
    }),
  }),
});
