import { z } from "zod";

import { defineMethod, defineRouter } from "./framework";
import {
  emptyParamsSchema,
  importInspectionFileSchema,
  mediaSchema,
  nonEmptyStringSchema,
  optionalStringArraySchema,
  optionalStringSchema,
  positiveIntSchema,
  releaseRowSchema,
  jobIdResultSchema,
} from "./schemas";

export const importRouter = defineRouter({
  reconcile: defineMethod({
    auth: "admin",
    summary: "Queue reconcile job for downloaded releases missing assets.",
    paramsSchema: emptyParamsSchema,
    resultSchema: jobIdResultSchema,
  }),

  inspect: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Inspect a local path and list candidate import files.",
    paramsSchema: emptyParamsSchema.extend({
      path: nonEmptyStringSchema,
    }),
    resultSchema: z.object({
      path: z.string(),
      files: z.array(importInspectionFileSchema),
    }),
  }),

  manual: defineMethod({
    auth: "admin",
    summary: "Queue a local book import with a fixed file selection.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      mediaType: mediaSchema,
      path: nonEmptyStringSchema,
      selectedPaths: optionalStringArraySchema,
      title: optionalStringSchema,
    }),
    resultSchema: z.object({
      release: releaseRowSchema,
      jobId: positiveIntSchema,
    }),
  }),
});
