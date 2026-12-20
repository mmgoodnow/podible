import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { RpcError, type RpcContext } from "./shared";
import { positiveIntSchema, emptyParamsSchema } from "./schemas";
import { catalogMovieSchema, moviePageExtrasSchema } from "../movies/types";
import { movieRequestViewSchema } from "../movies/contracts";
import { movieCatalog, searchMovieReleases } from "../movies/runtime";
import { movieRequestView } from "../movies/service";
import { withdrawMediaRequest } from "../media/request-lifecycle";
import { movieVersionSpecSchema, policyForMovieVersion } from "@podible/movies/versions";
import type { Access } from "../runtime/store-ports";

type MovieReads = Parameters<typeof movieRequestView>[0] & {
  readonly movies: Pick<Access<"movies">["movies"], "movieByTmdb" | "requestsForMovie" | "availableByTmdb" | "requests" | "requestById">;
};
export type MoviesStores = Access<"movies" | "getSettings" | "readSettings" | "transaction" | "admit">
  & Parameters<typeof movieRequestView>[0]
  & Parameters<typeof withdrawMediaRequest>[0]
  & Parameters<typeof searchMovieReleases>[0];

function owned(ctx: RpcContext<{ readonly movies: Pick<Access<"movies">["movies"], "requestById"> }>, requestId: number) {
  const request = ctx.repo.movies.requestById(requestId);
  if (!request || request.user_id !== ctx.session!.user_id)
    throw new RpcError(-32003, "Movie request not found");
  return request;
}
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
    handler(ctx: RpcContext<Access<"getSettings">>) {
      const s = ctx.repo.getSettings();
      return {
        catalogConfigured: Boolean(
          ctx.movieServices || s.movies.tmdbAccessToken || (s.movies.seerr.url && s.movies.seerr.apiKey),
        ),
        acquisitionConfigured: Boolean(
          ctx.movieServices ||
          (s.movies.managedRoot &&
            s.movies.plexUrl &&
            s.movies.plexSectionId &&
            s.movies.plexViewPath &&
            s.agents.apiKey &&
            (s.prowlarr.url ? s.prowlarr.apiKey : s.torznab.length)),
        ),
      };
    },
  }),
  search: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Search the movie catalog.",
    paramsSchema: z.object({ query: z.string().trim().min(1).max(200) }),
    resultSchema: z.object({ results: z.array(catalogMovieSchema) }),
    async handler(ctx: RpcContext<Access<"getSettings">>, input) {
      return {
        results: await (
          ctx.movieServices?.catalog ?? movieCatalog(ctx.repo.getSettings())
        ).search(input.query),
      };
    },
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
    }),
    async handler(ctx: RpcContext<MovieReads & Access<"getSettings">>, input) {
      const movie = ctx.repo.movies.movieByTmdb(input.tmdbId) ?? await (
        ctx.movieServices?.catalog ?? movieCatalog(ctx.repo.getSettings())
      ).get(input.tmdbId);
      const requests = ctx.repo.movies
        .requestsForMovie(ctx.session!.user_id, input.tmdbId)
        .map((r) => movieRequestView(ctx.repo, r.id));
      return { movie, requests, availableInLibrary: ctx.repo.movies.availableByTmdb(input.tmdbId) };
    },
  }),
  pageExtras: defineMethod({
    auth: "user", readOnly: true,
    summary: "Read optional movie credits, genres, runtime and related titles without blocking movie availability.",
    paramsSchema: z.object({ tmdbId: positiveIntSchema }).strict(),
    resultSchema: moviePageExtrasSchema.nullable(),
    async handler(ctx: RpcContext<Access<"readSettings">>, { tmdbId }) {
      const settings = ctx.repo.readSettings();
      const catalog = ctx.movieServices?.catalog ?? (settings?.movies.tmdbAccessToken.trim() ? movieCatalog(settings) : null);
      return await catalog?.pageExtras?.(tmdbId) ?? null;
    },
  }),
  request: defineMethod({
    auth: "user",
    summary: "Request a movie, sharing compatible acquisition work.",
    paramsSchema: z.object({ tmdbId: positiveIntSchema, version: movieVersionSpecSchema.optional() }).strict(),
    resultSchema: requestResult,
    async handler(ctx: RpcContext<MoviesStores>, input) {
      const movie = ctx.repo.movies.movieByTmdb(input.tmdbId) ?? await (
        ctx.movieServices?.catalog ?? movieCatalog(ctx.repo.getSettings())
      ).get(input.tmdbId);
      const result = ctx.repo.transaction(() => {
        const request = ctx.repo.movies.request(
          ctx.session!.user_id,
          movie,
          input.version ? policyForMovieVersion(ctx.repo.getSettings().movies.qualityPolicy, input.version)
            : ctx.repo.getSettings().movies.qualityPolicy,
        );
        ctx.repo.admit({kind:"movie",targetId:request.targetId,requestId:request.requestId,reason:"initial"});
        return movieRequestView(ctx.repo, request.requestId);
      });
      return { request: result };
    },
  }),
});
export const movieRequestsRouter = defineRouter({
  list: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List the user's movie requests and progress.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({ requests: z.array(movieRequestViewSchema) }),
    handler(ctx: RpcContext<MovieReads>) {
      return {
        requests: ctx.repo.movies
          .requests(ctx.session!.user_id)
          .map((r) => movieRequestView(ctx.repo, r.id)),
      };
    },
  }),
  get: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Read request availability and its semantic timeline.",
    paramsSchema: requestParams,
    resultSchema: requestResult,
    handler(ctx: RpcContext<MovieReads>, input) {
      owned(ctx, input.requestId);
      return { request: movieRequestView(ctx.repo, input.requestId) };
    },
  }),
  retry: defineMethod({
    auth: "user",
    summary:
      "Start a fresh movie search, retaining previous versions and downloads.",
    paramsSchema: requestParams,
    resultSchema: requestResult,
    handler(ctx: RpcContext<MoviesStores>, input) {
      const request = owned(ctx, input.requestId);
      if (request.withdrawn_at)
        throw new RpcError(
          -32602,
          "Request was withdrawn; request the movie again to resume",
        );
      ctx.repo.admit({kind:"movie",targetId:request.target_id,requestId:request.id,reason:"recovery"});
      return { request: movieRequestView(ctx.repo, input.requestId) };
    },
  }),
  checkUpgrade: defineMethod({
    auth: "user",
    summary:
      "Search for a policy-eligible upgrade without removing the current version.",
    paramsSchema: requestParams,
    resultSchema: requestResult,
    handler(ctx: RpcContext<MoviesStores>, input) {
      const request = owned(ctx, input.requestId);
      if (request.withdrawn_at)
        throw new RpcError(-32602, "Request was withdrawn");
      ctx.repo.admit({kind:"movie",targetId:request.target_id,requestId:request.id,reason:"upgrade"});
      return { request: movieRequestView(ctx.repo, input.requestId) };
    },
  }),
  withdraw: defineMethod({
    auth: "user",
    summary:
      "Withdraw this request; shared acquisitions continue for other users.",
    paramsSchema: requestParams,
    resultSchema: requestResult,
    handler(ctx: RpcContext<MoviesStores>, input) {
      const request = owned(ctx, input.requestId);
      withdrawMediaRequest(ctx.repo, "movies", request.id);
      return { request: movieRequestView(ctx.repo, input.requestId) };
    },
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
    async handler(ctx: RpcContext<MoviesStores>, input) {
      const request = owned(ctx, input.requestId);
      const target = ctx.repo.movies.target(request.target_id)!;
      const movie = ctx.repo.movies.movie(target.movie_id)!;
      const found = await (ctx.movieServices
        ? ctx.movieServices.search(movie, input.query)
        : searchMovieReleases(ctx.repo, ctx.repo.getSettings(), movie, input.query));
      return {
        searchId: ctx.repo.movies.saveReleaseSearch(
          ctx.session!.user_id,
          target.id,
          found.offers,
        ),
        warnings: found.warnings,
        results: found.offers.map((offer, index) => ({
          index,
          title: offer.title,
          provider: offer.provider,
          sizeBytes: offer.sizeBytes,
          seeders: offer.seeders,
        })),
      };
    },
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
    handler(ctx: RpcContext<MoviesStores>, input) {
      const request = owned(ctx, input.requestId);
      if (request.withdrawn_at)
        throw new RpcError(-32602, "Request was withdrawn");
      const offer = ctx.repo.movies.searchedOffer(
        ctx.session!.user_id,
        request.target_id,
        input.searchId,
        input.resultIndex,
      );
      if (!offer)
        throw new RpcError(
          -32602,
          "Release search expired or is not accessible; search again",
        );
      return ctx.repo.transaction(() => {
        const queued = ctx.repo.admit({kind:"movie",targetId:request.target_id,requestId:request.id,
          reason:"recovery",decision:{manualOffer:offer}});
        if (queued.primary?.shared)
          throw new RpcError(-32602,"An acquisition is already in progress for this movie");
        return { request: movieRequestView(ctx.repo, input.requestId) };
      });
    },
  }),
});
