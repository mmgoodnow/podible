import { z } from "zod";

import { defineMethod, defineRouter, userMutation, userQuery } from "./framework";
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
  search: defineMethod(userQuery, "Search Open Library for works to add.",
    emptyParamsSchema.extend({
      q: nonEmptyStringSchema,
      limit: limitSchema.optional(),
    }),
    z.object({
      results: z.array(openLibraryCandidateSchema.extend({ libraryBookId: positiveIntSchema.optional() })),
    })
  ),

  covers: defineMethod(userQuery, "List alternate Open Library cover candidates for a library book.",
    emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      limit: limitSchema.optional(),
    }),
    z.object({
      results: z.array(openLibraryCoverCandidateSchema),
    })
  ),

  setCover: defineMethod(userMutation, "Download and apply an Open Library cover ID to a library book.",
    emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      coverId: positiveIntSchema,
    }),
    z.object({
      book: libraryBookSchema,
      cover: z.object({
        coverId: positiveIntSchema,
        coverUrl: z.string(),
      }),
    })
  ),
});
