import { z } from "zod";
import { queuedSelection } from "../media/book-selection";

import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import {
  emptyParamsSchema,
  mediaSchema,
  nonEmptyStringSchema,
  optionalStringSchema,
  positiveIntSchema,
  torznabResultSchema,
} from "./schemas";

export const searchRouter = defineRouter({
  run: defineMethod(adminQuery, "Run Torznab search and return normalized results.",
    emptyParamsSchema.extend({
      query: nonEmptyStringSchema,
      media: mediaSchema,
    }),
    z.object({
      results: z.array(torznabResultSchema),
    })
  ),
});

function nullableInteger(value: unknown) {
  if (value === undefined || value === null || value === "") return null;
  if (typeof value === "number") return Math.trunc(value);
  return Number.parseInt(String(value), 10);
}

export const snatchRouter = defineRouter({
  create: defineMethod(adminMutation, "Queue acquisition for a chosen search result.",
    emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      provider: nonEmptyStringSchema,
      title: nonEmptyStringSchema,
      mediaType: mediaSchema,
      url: nonEmptyStringSchema,
      infoHash: optionalStringSchema,
      guid: optionalStringSchema,
      sizeBytes: z.preprocess(nullableInteger, z.number().int().nullable()),
      manifestationId: z.preprocess(nullableInteger, z.number().int().positive().nullable()),
      sequenceInManifestation: z.preprocess(nullableInteger, z.number().int().nonnegative().nullable()),
    }),
    queuedSelection
  ),

  createGroup: defineMethod(adminMutation, "Create a grouped manifestation from ordered search results.",
    emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      mediaType: mediaSchema,
      manifestation: z.object({
        label: optionalStringSchema.nullable(),
        editionNote: optionalStringSchema.nullable(),
      }),
      releases: z.array(torznabResultSchema).min(1),
    }),
    queuedSelection
  ),
});
