import { z } from "zod";

import { defineMethod, defineRouter, adminQuery } from "./framework";
import {
  emptyParamsSchema,
  importInspectionFileSchema,
  manualImportSelectionDecisionSchema,
  mediaSchema,
  nonEmptyStringSchema,
  optionalBooleanSchema,
  optionalPositiveIntSchema,
  optionalStringArraySchema,
  searchSelectionDecisionSchema,
} from "./schemas";

export const agentRouter = defineRouter({
  search: defineRouter({
    plan: defineMethod(adminQuery, "Run search selection planning (deterministic/agent) without snatching.",
      emptyParamsSchema.extend({
        query: nonEmptyStringSchema,
        media: mediaSchema,
        bookId: optionalPositiveIntSchema,
        forceAgent: optionalBooleanSchema,
        priorFailure: optionalBooleanSchema,
        rejectedUrls: optionalStringArraySchema,
      }),
      z.object({
        resultCount: z.number().int().nonnegative(),
        decision: searchSelectionDecisionSchema,
      })
    ),
  }),

  import: defineRouter({
    plan: defineMethod(adminQuery, "Run import-file selection planning (deterministic/agent) without importing.",
      emptyParamsSchema.extend({
        path: nonEmptyStringSchema,
        mediaType: mediaSchema,
        bookId: optionalPositiveIntSchema,
        forceAgent: optionalBooleanSchema,
        priorFailure: optionalBooleanSchema,
      }),
      z.object({
        path: z.string(),
        fileCount: z.number().int().nonnegative(),
        files: z.array(importInspectionFileSchema),
        decision: manualImportSelectionDecisionSchema,
      })
    ),
  }),
});
