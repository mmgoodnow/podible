import { z } from "zod";

import { defineMethod, defineRouter } from "./framework";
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
    plan: defineMethod({
      auth: "admin",
      readOnly: true,
      summary: "Run search selection planning (deterministic/agent) without snatching.",
      paramsSchema: emptyParamsSchema.extend({
        query: nonEmptyStringSchema,
        media: mediaSchema,
        bookId: optionalPositiveIntSchema,
        forceAgent: optionalBooleanSchema,
        priorFailure: optionalBooleanSchema,
        rejectedUrls: optionalStringArraySchema,
      }),
      resultSchema: z.object({
        resultCount: z.number().int().nonnegative(),
        decision: searchSelectionDecisionSchema,
      }),
    }),
  }),

  import: defineRouter({
    plan: defineMethod({
      auth: "admin",
      readOnly: true,
      summary: "Run import-file selection planning (deterministic/agent) without importing.",
      paramsSchema: emptyParamsSchema.extend({
        path: nonEmptyStringSchema,
        mediaType: mediaSchema,
        bookId: optionalPositiveIntSchema,
        forceAgent: optionalBooleanSchema,
        priorFailure: optionalBooleanSchema,
      }),
      resultSchema: z.object({
        path: z.string(),
        fileCount: z.number().int().nonnegative(),
        files: z.array(importInspectionFileSchema),
        decision: manualImportSelectionDecisionSchema,
      }),
    }),
  }),
});
