import { z } from "zod";

import { defineMethod, defineRouter } from "./framework";
import {
  emptyParamsSchema,
  libraryBookSchema,
  limitSchema,
  nonEmptyStringSchema,
  openLibraryCandidateSchema,
  openLibraryCoverCandidateSchema,
  positiveIntSchema,
} from "./schemas";

export const openLibraryRouter = defineRouter({
  search: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Search Open Library for works to add.",
    paramsSchema: emptyParamsSchema.extend({
      q: nonEmptyStringSchema,
      limit: limitSchema.optional(),
    }),
    resultSchema: z.object({
      results: z.array(openLibraryCandidateSchema.extend({ libraryBookId: positiveIntSchema.optional() })),
    }),
  }),

  covers: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List alternate Open Library cover candidates for a library book.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      limit: limitSchema.optional(),
    }),
    resultSchema: z.object({
      results: z.array(openLibraryCoverCandidateSchema),
    }),
  }),

  setCover: defineMethod({
    auth: "user",
    summary: "Download and apply an Open Library cover ID to a library book.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      coverId: positiveIntSchema,
    }),
    resultSchema: z.object({
      book: libraryBookSchema,
      cover: z.object({
        coverId: positiveIntSchema,
        coverUrl: z.string(),
      }),
    }),
  }),
});
