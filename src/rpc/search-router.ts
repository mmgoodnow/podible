import { runSearch } from "../library/service";
import { queueBookSelection, queuedSelection } from "../media/book-selection";
import { z } from "zod";

import { defineMethod, defineRouter } from "./framework";
import {
  emptyParamsSchema,
  mediaSchema,
  nonEmptyStringSchema,
  optionalStringSchema,
  positiveIntSchema,
  torznabResultSchema,
} from "./schemas";
import type { RpcContext } from "./shared";
import type { Access } from "../runtime/store-ports";

export type SearchStores = Access<"getSettings">
  & Parameters<typeof queueBookSelection>[0];

export const searchRouter = defineRouter({
  run: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Run Torznab search and return normalized results.",
    paramsSchema: emptyParamsSchema.extend({
      query: nonEmptyStringSchema,
      media: mediaSchema,
    }),
    resultSchema: z.object({
      results: z.array(torznabResultSchema),
    }),
    async handler(ctx: RpcContext<SearchStores>, params) {
      const results = await runSearch(ctx.repo.getSettings(), {
        query: params.query.trim(),
        media: params.media,
      });
      return { results };
    },
  }),
});

export const snatchRouter = defineRouter({
  create: defineMethod({
    auth: "admin",
    summary: "Queue acquisition for a chosen search result.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      provider: nonEmptyStringSchema,
      title: nonEmptyStringSchema,
      mediaType: mediaSchema,
      url: nonEmptyStringSchema,
      infoHash: optionalStringSchema,
      guid: optionalStringSchema,
      sizeBytes: z.preprocess((value) => {
        if (value === undefined || value === null || value === "") return null;
        if (typeof value === "number") return Math.trunc(value);
        return Number.parseInt(String(value), 10);
      }, z.number().int().nullable()),
      manifestationId: z.preprocess((value) => {
        if (value === undefined || value === null || value === "") return null;
        if (typeof value === "number") return Math.trunc(value);
        return Number.parseInt(String(value), 10);
      }, z.number().int().positive().nullable()),
      sequenceInManifestation: z.preprocess((value) => {
        if (value === undefined || value === null || value === "") return null;
        if (typeof value === "number") return Math.trunc(value);
        return Number.parseInt(String(value), 10);
      }, z.number().int().nonnegative().nullable()),
    }),
    resultSchema: queuedSelection,
    async handler(ctx: RpcContext<SearchStores>, params) {
      return queueBookSelection(ctx.repo,{...params,parts:[params]});
    },
  }),

  createGroup: defineMethod({
    auth: "admin",
    summary: "Create a grouped manifestation from ordered search results.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      mediaType: mediaSchema,
      manifestation: z.object({
        label: optionalStringSchema.nullable(),
        editionNote: optionalStringSchema.nullable(),
      }),
      releases: z.array(torznabResultSchema).min(1),
    }),
    resultSchema: queuedSelection,
    async handler(ctx: RpcContext<SearchStores>, params) {
      return queueBookSelection(ctx.repo,{...params,parts:params.releases});
    },
  }),
});
