import { z } from "zod";
import { defineMethod, defineRouter, userMutation, userQuery } from "./framework";
import { positiveIntSchema, emptyParamsSchema } from "./schemas";
import { catalogMovieSchema, movieCopies, moviePageExtrasSchema } from "../movies/types";
import { movieRequestViewSchema } from "../movies/contracts";
import { movieVersionSpecSchema } from "@podible/movies/versions";
import { catalogPage, catalogSelection } from "./library-router";

const requestParams = z.object({ requestId: positiveIntSchema });
const requestResult = z.object({ request: movieRequestViewSchema });

export const moviesRouter = defineRouter({
  status: defineMethod(userQuery, "Read movie feature availability without exposing settings secrets.",
    emptyParamsSchema,
    z.object({
      catalogConfigured: z.boolean(),
      acquisitionConfigured: z.boolean(),
    })
  ),
  search: defineMethod(userQuery, "Search the movie catalog.",
    z.object({ query: z.string().trim().min(1).max(200) }),
    z.object({ results: z.array(catalogMovieSchema) })
  ),
  get: defineMethod(userQuery, "Read a movie and the current user's requests.",
    z.object({ tmdbId: positiveIntSchema }),
    z.object({
      movie: catalogMovieSchema,
      requests: z.array(movieRequestViewSchema),
      availableInLibrary: z.boolean(),
      availableCopies: movieCopies,
    })
  ),
  pageExtras: defineMethod(userQuery,
    "Read optional movie credits, genres, runtime and related titles without blocking movie availability.",
    z.object({ tmdbId: positiveIntSchema }).strict(), moviePageExtrasSchema.nullable()),
  request: defineMethod(userMutation, "Request a movie, sharing compatible acquisition work.",
    z.object({ tmdbId: positiveIntSchema, version: movieVersionSpecSchema.optional() }).strict(),
    requestResult
  ),
});
export const movieRequestsRouter = defineRouter({
  list: defineMethod(userQuery, "List my movie requests and progress or my requests for a registered family.",
    z.union([z.strictObject({}), catalogSelection]),
    z.union([
      z.strictObject({ requests: z.array(movieRequestViewSchema) }),
      catalogPage.extend({ requests: z.array(movieRequestViewSchema).length(0) }),
    ])
  ),
  get: defineMethod(userQuery, "Read request availability and its semantic timeline.",
    requestParams, requestResult),
  retry: defineMethod(userMutation, "Start a fresh movie search, retaining previous versions and downloads.",
    requestParams, requestResult),
  checkUpgrade: defineMethod(userMutation, "Search for a policy-eligible upgrade without removing the current version.",
    requestParams, requestResult),
  withdraw: defineMethod(userMutation, "Withdraw this request; shared acquisitions continue for other users.",
    requestParams, requestResult),
  searchReleases: defineMethod(userQuery, "Search releases and return opaque, user-scoped references valid for 30 minutes.",
    requestParams.extend({
      query: z.string().trim().max(200).optional(),
    }),
    z.object({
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
    })
  ),
  selectRelease: defineMethod(userMutation,
    "Acquire one previously searched release, with semantic and post-download verification.",
    requestParams.extend({
      searchId: z.string().uuid(),
      resultIndex: z.number().int().nonnegative(),
    }),
    requestResult
  ),
});
