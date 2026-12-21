import {
  initTRPC, TRPCError, type TRPCDefaultErrorShape, type TRPCMutationProcedure, type TRPCQueryProcedure,
} from "@trpc/server";
import { z } from "zod";
import { authRouter } from "./rpc/auth-router";
import type { RpcMethodDefinition } from "./rpc/framework";
import { catalogSelection, libraryRouter } from "./rpc/library-router";
import { bookWebRouter } from "./rpc/book-web-router";
import { openLibraryRouter } from "./rpc/openlibrary-router";
import { importRouter } from "./rpc/import-router";
import { RpcError } from "./rpc/shared";
import { publicFailureMessage } from "./rpc/public-error";
import type { RpcContext } from "./http/rpc-context";
import { moviesRouter, movieRequestsRouter } from "./rpc/movies-router";
import { issuesRouter } from "./rpc/issues-router";
import { movieShadowRouter } from "./rpc/movie-shadow-router";
import { movieDualWriteRouter } from "./rpc/movie-dual-write-router";
import { indexerFeedsRouter } from "./rpc/indexer-feeds-router";
import { tvShadowRouter } from "./rpc/tv-shadow-router";
import { retentionRouter } from "./rpc/retention-router";
import { tvRouter } from "./rpc/tv-router";
import { settingsRouter } from "./rpc/settings-router";
import { jobsRouter } from "./rpc/jobs-router";
import { downloadsRouter } from "./rpc/downloads-router";
import { adminWebRouter } from "./rpc/admin-web-router";
import { recoveryRouter } from "./rpc/recovery-router";
import { catalogRouter } from "./rpc/catalog-router";
import { stewardshipRouter } from "./rpc/stewardship-router";
import { tvRetentionRouter } from "./rpc/tv-retention-router";
import { torrentRetirementRouter } from "./rpc/torrent-retirement-router";
import { transferMetricsRouter } from "./rpc/transfer-metrics-router";
import { crossSeedRouter } from "./rpc/cross-seed-router";
import { notificationsRouter } from "./rpc/notifications-router";
import { transferScope } from "./runtime/acquisition-transfer-contracts";

const t = initTRPC.context<RpcContext>().create({
  isDev: false,
  errorFormatter({ shape, error }) {
    return shape.data.code === "INTERNAL_SERVER_ERROR"
      ? { ...shape, message: publicFailureMessage(error) }
      : shape;
  },
  sse: { ping: { enabled: true, intervalMs: 20_000 }, client: { reconnectAfterInactivityMs: 50_000 } },
});
const id = z.number().int().positive();
const page = { limit: id.max(200).optional(), cursor: id.optional() };
const familyPage = catalogSelection.extend(page);
const libraryPage = z.union([z.strictObject({ ...page, q: z.string().optional() }), familyPage]);
// Infinite queries add transport metadata. Keep every selector for strict validation.
const libraryPageInput = z.preprocess((input: z.input<typeof libraryPage>) => {
  if (!input || typeof input !== "object" || Array.isArray(input) || !("direction" in input)) return input;
  const { direction, ...params } = input;
  return direction === "forward" || direction === "backward" ? params : input;
}, libraryPage);
const bookInput = z.object({ bookId: id });
const media = z.enum(["audio", "ebook"]);
function freshArtwork<T extends { coverUrl: string | null; updatedAt: string }>(book: T): T {
  return book.coverUrl
    ? { ...book, coverUrl: `${book.coverUrl}${book.coverUrl.includes("?") ? "&" : "?"}v=${encodeURIComponent(book.updatedAt)}` }
    : book;
}
const procedure = t.procedure.use(async ({ next }) => {
  const result = await next();
  if (!result.ok && result.error.cause instanceof RpcError) {
    const cause = result.error.cause;
    const notFound =
      cause.data !== null &&
      typeof cause.data === "object" &&
      "error" in cause.data &&
      cause.data.error === "not_found";
    throw new TRPCError({
      code:
        cause.code === -32001
          ? "UNAUTHORIZED"
          : cause.code === -32003
            ? "FORBIDDEN"
            : cause.code === -32602
              ? "BAD_REQUEST"
              : notFound
                ? "NOT_FOUND"
                : "INTERNAL_SERVER_ERROR",
      message: cause.message,
      cause,
    });
  }
  return result;
});

type WebOptions<Params, Result, Input> = {
  input?: z.ZodType<Params, Input>;
  map?: (result: Result) => Result;
};

type Forwarded<Input, Output> = {
  // Infer from the schema, not t.router's contextual procedure type.
  input: NoInfer<Input>;
  output: Output;
  meta: object;
  errorShape: TRPCDefaultErrorShape;
};

// Only explicitly listed methods are exposed. Even a narrower web input must
// pass the method's own permission check and validation in the checked dispatcher.
type WebMethod = RpcMethodDefinition<Record<string, unknown>>;
type WebProcedure<M extends WebMethod, Input = z.input<M["paramsSchema"]>> = M["readOnly"] extends true
  ? TRPCQueryProcedure<Forwarded<Input, z.output<M["resultSchema"]>>>
  : TRPCMutationProcedure<Forwarded<Input, z.output<M["resultSchema"]>>>;

function forward<
  M extends WebMethod,
  WebInput = z.input<M["paramsSchema"]>,
>(
  method: M,
  options?: WebOptions<z.output<M["paramsSchema"]>, z.output<M["resultSchema"]>, WebInput>,
): WebProcedure<M, WebInput>;
function forward<P extends Record<string, unknown>, R>(
  method: RpcMethodDefinition<P, R>,
  options?: WebOptions<P, R, unknown>,
) {
  const route = procedure.input(options?.input ?? method.paramsSchema).output(method.resultSchema);
  const resolve = async ({ ctx, input, path }: { ctx: RpcContext; input: Record<string, unknown>; path: string }) => {
    const result = await ctx.execute(method, input, path);
    return options?.map ? options.map(result) : result;
  };
  return method.readOnly ? route.query(resolve) : route.mutation(resolve);
}

// Only the listed keys are forwarded, never new siblings added to the RPC router.
function web<Routes extends Record<string, WebMethod>, K extends keyof Routes & string>(
  router: { routes: Routes }, ...names: K[]
) {
  return Object.fromEntries(names.map(name => [name, forward(router.routes[name]!)])) as {
    [Name in K]: WebProcedure<Routes[Name]>
  };
}

export const appRouter = t.router({
  notifications: web(notificationsRouter, "watchStatus", "setWatch"),
  acquisition: t.router({
    changes: procedure.subscription(({ ctx, signal }) => {
      const stream = ctx.changes(signal);
      if (stream === "signed-out") throw new TRPCError({ code: "UNAUTHORIZED" });
      if (stream === "unavailable") throw new TRPCError({ code: "SERVICE_UNAVAILABLE" });
      return stream;
    }),
    transfer: procedure.input(transferScope).subscription(({ ctx, input, signal }) => {
      const stream = ctx.transfer(input, signal);
      if (stream === "signed-out") throw new TRPCError({ code: "UNAUTHORIZED" });
      if (stream === "forbidden") throw new TRPCError({ code: "FORBIDDEN" });
      return stream;
    }),
  }),
  crossSeed: web(crossSeedRouter, "startBackfill", "backfillLatest", "backfillStatus", "cancelBackfill"),
  transferMetrics: web(transferMetricsRouter, "published", "status", "library"),
  tvRetention: web(tvRetentionRouter, "audit", "preview", "evict"),
  torrentRetirement: web(torrentRetirementRouter, "preview", "get"),
  stewardship: web(stewardshipRouter, "status", "collect"),
  catalog: web(catalogRouter, "recent", "discovery", "backdrop", "available", "tvEntry"),
  recovery: web(recoveryRouter, "inventory", "preview", "operation", "recover"),
  issues: web(issuesRouter, "create", "listMine", "inbox", "diagnose"),
  adminWeb: web(adminWebRouter,
    "migrationPlan", "migrationPreview", "importReview", "importInventory",
    "confirmImport", "migrationRehearsal", "prepareMigrationRehearsal", "advanceMigrationRehearsal",
    "users", "plexServers", "selectPlexServer", "ops",
    "retryCopyDispatch", "refresh",
  ),
  settings: web(settingsRouter, "indexers", "get", "update"),
  jobs: web(jobsRouter, "list", "get", "retry"),
  downloads: web(downloadsRouter, "list", "get", "retry"),
  tv: web(tvRouter,
    "search", "details", "request", "myRequests",
    "requestCards", "myRequest", "withdraw", "retryMyRequest",
    "status", "list", "get", "sync",
    "backfill", "retry",
  ),
  retention: web(retentionRouter, "status", "audit", "preview", "evict"),
  tvShadow: web(tvShadowRouter, "status", "list", "get", "sync", "retry"),
  indexerFeeds: web(indexerFeedsRouter, "releases", "status", "sync"),
  book: web(bookWebRouter,
    "audioEditionRequests", "requestAudioEdition", "diagnostics", "activity",
    "editions", "chapters",
  ),
  openlibrary: t.router({
    ...web(openLibraryRouter, "search", "covers"),
    setCover: forward(openLibraryRouter.routes.setCover, {
      map: result => ({ ...result, book: freshArtwork(result.book) }),
    }),
  }),
  import: t.router({
    inspect: forward(importRouter.routes.inspect),
    manual: forward(importRouter.routes.manual, {
      input: bookInput.extend({
        mediaType: media,
        path: z.string().trim().min(1),
        selectedPaths: z.array(z.string()).optional(),
        title: z.string().optional(),
      }),
    }),
  }),
  movieDualWrite: web(movieDualWriteRouter, "status", "list", "sync", "backfill"),
  movieShadow: web(movieShadowRouter, "status", "list", "get", "sync", "retry", "review"),
  movies: web(moviesRouter, "status", "search", "get", "pageExtras", "request"),
  requests: t.router({
    list: forward(movieRequestsRouter.routes.list, { input: z.union([z.strictObject({}), familyPage]) }),
    ...web(movieRequestsRouter, "get", "retry", "checkUpgrade", "withdraw", "searchReleases", "selectRelease"),
  }),
  auth: web(authRouter, "me"),
  library: t.router({
    bootstrap: forward(libraryRouter.routes.bootstrap, {
      map: result => ({ ...result, library: { ...result.library, items: result.library.items.map(freshArtwork) } }),
    }),
    create: forward(libraryRouter.routes.create),
    acquire: forward(libraryRouter.routes.acquire, {
      input: bookInput.extend({
        media: z.array(media).min(1).optional(),
        forceAgent: z.boolean().optional(),
        priorFailure: z.boolean().optional(),
        rejectedUrls: z.array(z.string()).optional(),
        rejectedGuids: z.array(z.string()).optional(),
        rejectedInfoHashes: z.array(z.string()).optional(),
      }),
    }),
    series: forward(libraryRouter.routes.series, {
      map: result => ({ ...result, libraryBooks: result.libraryBooks.map(freshArtwork) }),
    }),
    author: forward(libraryRouter.routes.author, {
      map: result => ({ ...result, libraryBooks: result.libraryBooks.map(freshArtwork) }),
    }),
    reportImportIssue: forward(libraryRouter.routes.reportImportIssue, {
      input: bookInput.extend({ mediaType: media, releaseId: id.optional(), manifestationId: id.optional() }),
    }),
    ...web(libraryRouter,
      "transcriptStatus", "requestTranscription", "searchReleases", "createManifestationFromSearch",
      "rehydrate", "withdraw", "delete",
    ),
    list: forward(libraryRouter.routes.list, {
      input: libraryPageInput,
      map: result => ({ ...result, items: result.items.map(freshArtwork) }),
    }),
    get: forward(libraryRouter.routes.get, {
      map: result => "book" in result ? { ...result, book: freshArtwork(result.book) } : result,
    }),
  }),
});

export type AppRouter = typeof appRouter;
