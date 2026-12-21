import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { positiveIntSchema, emptyParamsSchema } from "./schemas";
import { catalogMovieSchema, movieCopies, moviePageExtrasSchema } from "../movies/types";
import { movieRequestViewSchema } from "../movies/contracts";
import { movieVersionSpecSchema } from "@podible/movies/versions";
import { catalogPage, catalogSelection } from "./library-router";

const requestParams = z.object({ requestId: positiveIntSchema });
const requestResult = z.object({ request: movieRequestViewSchema });

export const moviesRouter = defineRouter({
  status: defineMethod({
    auth: "user",
    readOnly: true,
    summary:
      "Read movie feature availability without exposing settings secrets.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      catalogConfigured: z.boolean(),
      acquisitionConfigured: z.boolean(),
    }),
  }),
  search: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Search the movie catalog.",
    paramsSchema: z.object({ query: z.string().trim().min(1).max(200) }),
    resultSchema: z.object({ results: z.array(catalogMovieSchema) }),
  }),
  get: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Read a movie and the current user's requests.",
    paramsSchema: z.object({ tmdbId: positiveIntSchema }),
    resultSchema: z.object({
      movie: catalogMovieSchema,
      requests: z.array(movieRequestViewSchema),
      availableInLibrary: z.boolean(),
      availableCopies: movieCopies,
    }),
  }),
  pageExtras: defineMethod({
    auth: "user", readOnly: true,
    summary: "Read optional movie credits, genres, runtime and related titles without blocking movie availability.",
    paramsSchema: z.object({ tmdbId: positiveIntSchema }).strict(),
    resultSchema: moviePageExtrasSchema.nullable(),
  }),
  request: defineMethod({
    auth: "user",
    summary: "Request a movie, sharing compatible acquisition work.",
    paramsSchema: z.object({ tmdbId: positiveIntSchema, version: movieVersionSpecSchema.optional() }).strict(),
    resultSchema: requestResult,
  }),
});
export const movieRequestsRouter = defineRouter({
  list: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List my movie requests and progress or my requests for a registered family.",
    paramsSchema: z.union([z.strictObject({}), catalogSelection]),
    resultSchema: z.union([
      z.strictObject({ requests: z.array(movieRequestViewSchema) }),
      catalogPage.extend({ requests: z.array(movieRequestViewSchema).length(0) }),
    ]),
  }),
  get: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Read request availability and its semantic timeline.",
    paramsSchema: requestParams,
    resultSchema: requestResult,
  }),
  retry: defineMethod({
    auth: "user",
    summary:
      "Start a fresh movie search, retaining previous versions and downloads.",
    paramsSchema: requestParams,
    resultSchema: requestResult,
  }),
  checkUpgrade: defineMethod({
    auth: "user",
    summary:
      "Search for a policy-eligible upgrade without removing the current version.",
    paramsSchema: requestParams,
    resultSchema: requestResult,
  }),
  withdraw: defineMethod({
    auth: "user",
    summary:
      "Withdraw this request; shared acquisitions continue for other users.",
    paramsSchema: requestParams,
    resultSchema: requestResult,
  }),
  searchReleases: defineMethod({
    auth: "user",
    readOnly: true,
    summary:
      "Search releases and return opaque, user-scoped references valid for 30 minutes.",
    paramsSchema: requestParams.extend({
      query: z.string().trim().max(200).optional(),
    }),
    resultSchema: z.object({
      searchId: z.string().uuid(),
      warnings: z.array(z.string()),
      results: z.array(
        z.object({
          index: z.number(),
          title: z.string(),
          provider: z.string(),
          sizeBytes: z.number().nullable(),
          seeders: z.number().nullable(),
        }),
      ),
    }),
  }),
  selectRelease: defineMethod({
    auth: "user",
    summary:
      "Acquire one previously searched release, with semantic and post-download verification.",
    paramsSchema: requestParams.extend({
      searchId: z.string().uuid(),
      resultIndex: z.number().int().nonnegative(),
    }),
    resultSchema: requestResult,
  }),
});
