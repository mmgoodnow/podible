import { z } from "zod";

import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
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
  reconcile: defineMethod(adminMutation, "Queue reconcile job for downloaded releases missing assets.",
    emptyParamsSchema, jobIdResultSchema),

  inspect: defineMethod(adminQuery, "Inspect a local path and list candidate import files.",
    emptyParamsSchema.extend({
      path: nonEmptyStringSchema,
    }),
    z.object({
      path: z.string(),
      files: z.array(importInspectionFileSchema),
    })
  ),

  manual: defineMethod(adminMutation, "Queue a local book import with a fixed file selection.",
    emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      mediaType: mediaSchema,
      path: nonEmptyStringSchema,
      selectedPaths: optionalStringArraySchema,
      title: optionalStringSchema,
    }),
    z.object({
      release: releaseRowSchema,
      jobId: positiveIntSchema,
    })
  ),
});
