import {
  initTRPC, TRPCError, type TRPCDefaultErrorShape, type TRPCMutationProcedure, type TRPCQueryProcedure,
} from "@trpc/server";
import { z } from "zod";
import { authRouter } from "./rpc/auth-router";
import { executeMethod, type RpcMethodDefinition } from "./rpc/framework";
import { libraryRouter } from "./rpc/library-router";
import { bookWebRouter } from "./rpc/book-web-router";
import { openLibraryRouter } from "./rpc/openlibrary-router";
import { importRouter } from "./rpc/import-router";
import { RpcError, type RpcContext } from "./rpc/shared";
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
import { canWatchTransfer, transferSamples } from "./runtime/acquisition-transfer";
import { transferScope } from "./runtime/acquisition-transfer-contracts";
import { acquisitionStreams } from "./application/acquisition-streams";

const t = initTRPC.context<RpcContext>().create({
  sse: { ping: { enabled: true, intervalMs: 20_000 }, client: { reconnectAfterInactivityMs: 50_000 } },
});
const id = z.number().int().positive();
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
      message:
        cause.code === -32000 && !notFound
          ? "The operation could not be completed"
          : cause.message,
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
// pass the method's own permission check and validation in executeMethod.
function forward<
  P extends Record<string, unknown>, R, Schema extends z.ZodType<P>,
  Read extends boolean, WebInput = z.input<Schema>,
>(
  method: RpcMethodDefinition<P, R> & { paramsSchema: Schema; readOnly: Read },
  options?: WebOptions<P, R, WebInput>,
): Read extends true ? TRPCQueryProcedure<Forwarded<WebInput, R>> : TRPCMutationProcedure<Forwarded<WebInput, R>>;
function forward<P extends Record<string, unknown>, R>(
  method: RpcMethodDefinition<P, R>,
  options?: WebOptions<P, R, unknown>,
) {
  const route = procedure.input(options?.input ?? method.paramsSchema).output(method.resultSchema);
  const resolve = async ({ ctx, input }: { ctx: RpcContext; input: Record<string, unknown> }) => {
    const result = await executeMethod(method, ctx, input);
    return options?.map ? options.map(result) : result;
  };
  return method.readOnly ? route.query(resolve) : route.mutation(resolve);
}

function streamViewer({ session, repo }: RpcContext) {
  if (!session) return null;
  const { id, user_id: userId, token_hash: token } = session;
  return { id, userId, current() {
    const row = repo.identity.getSessionByTokenHash(token);
    return row && { id: row.id, userId: row.user_id, expiresAt: row.expires_at };
  } };
}

type WatchReads = Parameters<typeof canWatchTransfer>[0];
function bindWatchReads({ catalog, movies, tv }: WatchReads): WatchReads {
  return {
    catalog: { getBookRow: catalog.getBookRow.bind(catalog), claims: catalog.claims.bind(catalog) },
    movies: { requestById: movies.requestById.bind(movies) },
    tv: { publishedEpisodeIds: tv.publishedEpisodeIds.bind(tv), showRequests: tv.showRequests.bind(tv) },
  };
}

// transferSamples coalesces concurrent provider reads by the identity of this binding.
type SampleReads = Parameters<typeof transferSamples>[0];
const sampleReads = new WeakMap<SampleReads, SampleReads>();
function bindSampleReads(store: SampleReads): SampleReads {
  const existing = sampleReads.get(store);
  if (existing) return existing;
  const { bookReleases, bookTorrents, releaseHealth, movies, tv } = store;
  const reads: SampleReads = {
    activeBookDownloads: store.activeBookDownloads.bind(store),
    getJobStatus: store.getJobStatus.bind(store),
    getJobStatuses: store.getJobStatuses.bind(store),
    readSettings: store.readSettings.bind(store),
    bookReleases: { get: bookReleases.get.bind(bookReleases) },
    bookTorrents: { get: bookTorrents.get.bind(bookTorrents), members: bookTorrents.members.bind(bookTorrents) },
    releaseHealth: { assertEligible: releaseHealth.assertEligible.bind(releaseHealth) },
    movies: { requestById: movies.requestById.bind(movies), latestAcquisition: movies.latestAcquisition.bind(movies),
      latestTransferStage: movies.latestTransferStage.bind(movies), downloads: movies.downloads.bind(movies) },
    tv: { showDownloadingAcquisitions: tv.showDownloadingAcquisitions.bind(tv), downloadBindings: tv.downloadBindings.bind(tv) },
  };
  sampleReads.set(store, reads);
  return reads;
}

export const appRouter = t.router({
  notifications: t.router({
    watchStatus: forward(notificationsRouter.routes.watchStatus),
    setWatch: forward(notificationsRouter.routes.setWatch),
  }),
  acquisition: t.router({
    changes: procedure.subscription(({ ctx, signal }) => {
      const events = ctx.acquisitionEvents;
      const stream = acquisitionStreams.changes({
        viewer: streamViewer(ctx),
        changes: events && (stop => events.changes(stop)),
      }, signal ?? ctx.request.signal);
      if (stream === "signed-out") throw new TRPCError({ code: "UNAUTHORIZED" });
      if (stream === "unavailable") throw new TRPCError({ code: "SERVICE_UNAVAILABLE" });
      return stream;
    }),
    transfer: procedure.input(transferScope).subscription(({ ctx, input, signal }) => {
      const viewer = streamViewer(ctx);
      const { repo, acquisitionTransmission, bookTorrentClient } = ctx;
      const grants = bindWatchReads(repo);
      const stream = acquisitionStreams.transfer({
        viewer,
        canWatch: () => !!viewer && canWatchTransfer(grants, viewer.userId, input),
        samples: (authorized, stop) => transferSamples(bindSampleReads(repo), input, authorized, stop, acquisitionTransmission, bookTorrentClient),
      }, signal ?? ctx.request.signal);
      if (stream === "signed-out") throw new TRPCError({ code: "UNAUTHORIZED" });
      if (stream === "forbidden") throw new TRPCError({ code: "FORBIDDEN" });
      return stream;
    }),
  }),
  crossSeed: t.router({
    startBackfill: forward(crossSeedRouter.routes.startBackfill),
    backfillLatest: forward(crossSeedRouter.routes.backfillLatest),
    backfillStatus: forward(crossSeedRouter.routes.backfillStatus),
    cancelBackfill: forward(crossSeedRouter.routes.cancelBackfill),
  }),
  transferMetrics: t.router({
    published: forward(transferMetricsRouter.routes.published),
    status: forward(transferMetricsRouter.routes.status),
    library: forward(transferMetricsRouter.routes.library),
  }),
  tvRetention: t.router({
    audit: forward(tvRetentionRouter.routes.audit),
    preview: forward(tvRetentionRouter.routes.preview),
    evict: forward(tvRetentionRouter.routes.evict),
  }),
  torrentRetirement: t.router({
    preview: forward(torrentRetirementRouter.routes.preview),
    get: forward(torrentRetirementRouter.routes.get),
  }),
  stewardship: t.router({
    status: forward(stewardshipRouter.routes.status),
    collect: forward(stewardshipRouter.routes.collect),
  }),
  catalog: t.router({
    recent: forward(catalogRouter.routes.recent),
    discovery: forward(catalogRouter.routes.discovery),
    backdrop: forward(catalogRouter.routes.backdrop),
    available: forward(catalogRouter.routes.available),
    tvEntry: forward(catalogRouter.routes.tvEntry),
  }),
  recovery: t.router({
    inventory: forward(recoveryRouter.routes.inventory),
    preview: forward(recoveryRouter.routes.preview),
    operation: forward(recoveryRouter.routes.operation),
    recover: forward(recoveryRouter.routes.recover),
  }),
  issues: t.router({
    create: forward(issuesRouter.routes.create),
    listMine: forward(issuesRouter.routes.listMine),
    inbox: forward(issuesRouter.routes.inbox),
    diagnose: forward(issuesRouter.routes.diagnose),
  }),
  adminWeb: t.router({
    migrationPlan: forward(adminWebRouter.routes.migrationPlan),
    migrationPreview: forward(adminWebRouter.routes.migrationPreview),
    importReview: forward(adminWebRouter.routes.importReview),
    importInventory: forward(adminWebRouter.routes.importInventory),
    confirmImport: forward(adminWebRouter.routes.confirmImport),
    migrationRehearsal: forward(adminWebRouter.routes.migrationRehearsal),
    prepareMigrationRehearsal: forward(adminWebRouter.routes.prepareMigrationRehearsal),
    advanceMigrationRehearsal: forward(adminWebRouter.routes.advanceMigrationRehearsal),
    users: forward(adminWebRouter.routes.users),
    plexServers: forward(adminWebRouter.routes.plexServers),
    selectPlexServer: forward(adminWebRouter.routes.selectPlexServer),
    ops: forward(adminWebRouter.routes.ops),
    retryCopyDispatch: forward(adminWebRouter.routes.retryCopyDispatch),
    refresh: forward(adminWebRouter.routes.refresh),
  }),
  settings: t.router({
    indexers: forward(settingsRouter.routes.indexers),
    get: forward(settingsRouter.routes.get),
    update: forward(settingsRouter.routes.update),
  }),
  jobs: t.router({
    list: forward(jobsRouter.routes.list),
    get: forward(jobsRouter.routes.get),
    retry: forward(jobsRouter.routes.retry),
  }),
  downloads: t.router({
    list: forward(downloadsRouter.routes.list),
    get: forward(downloadsRouter.routes.get),
    retry: forward(downloadsRouter.routes.retry),
  }),
  tv: t.router({
    search: forward(tvRouter.routes.search),
    details: forward(tvRouter.routes.details),
    request: forward(tvRouter.routes.request),
    myRequests: forward(tvRouter.routes.myRequests),
    requestCards: forward(tvRouter.routes.requestCards),
    myRequest: forward(tvRouter.routes.myRequest),
    withdraw: forward(tvRouter.routes.withdraw),
    retryMyRequest: forward(tvRouter.routes.retryMyRequest),
    status: forward(tvRouter.routes.status),
    list: forward(tvRouter.routes.list),
    get: forward(tvRouter.routes.get),
    sync: forward(tvRouter.routes.sync),
    backfill: forward(tvRouter.routes.backfill),
    retry: forward(tvRouter.routes.retry),
  }),
  retention: t.router({
    status: forward(retentionRouter.routes.status),
    audit: forward(retentionRouter.routes.audit),
    preview: forward(retentionRouter.routes.preview),
    evict: forward(retentionRouter.routes.evict),
  }),
  tvShadow: t.router({
    status: forward(tvShadowRouter.routes.status),
    list: forward(tvShadowRouter.routes.list),
    get: forward(tvShadowRouter.routes.get),
    sync: forward(tvShadowRouter.routes.sync),
    retry: forward(tvShadowRouter.routes.retry),
  }),
  indexerFeeds: t.router({
    releases: forward(indexerFeedsRouter.routes.releases),
    status: forward(indexerFeedsRouter.routes.status),
    sync: forward(indexerFeedsRouter.routes.sync),
  }),
  book: t.router({
    audioEditionRequests: forward(bookWebRouter.routes.audioEditionRequests),
    requestAudioEdition: forward(bookWebRouter.routes.requestAudioEdition),
    diagnostics: forward(bookWebRouter.routes.diagnostics),
    activity: forward(bookWebRouter.routes.activity),
    editions: forward(bookWebRouter.routes.editions),
    chapters: forward(bookWebRouter.routes.chapters),
  }),
  openlibrary: t.router({
    search: forward(openLibraryRouter.routes.search),
    covers: forward(openLibraryRouter.routes.covers),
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
  movieDualWrite: t.router({
    status: forward(movieDualWriteRouter.routes.status),
    list: forward(movieDualWriteRouter.routes.list),
    sync: forward(movieDualWriteRouter.routes.sync),
    backfill: forward(movieDualWriteRouter.routes.backfill),
  }),
  movieShadow: t.router({
    status: forward(movieShadowRouter.routes.status),
    list: forward(movieShadowRouter.routes.list),
    get: forward(movieShadowRouter.routes.get),
    sync: forward(movieShadowRouter.routes.sync),
    retry: forward(movieShadowRouter.routes.retry),
    review: forward(movieShadowRouter.routes.review),
  }),
  movies: t.router({
    status: forward(moviesRouter.routes.status),
    search: forward(moviesRouter.routes.search),
    get: forward(moviesRouter.routes.get),
    pageExtras: forward(moviesRouter.routes.pageExtras),
    request: forward(moviesRouter.routes.request),
  }),
  requests: t.router({
    list: forward(movieRequestsRouter.routes.list),
    get: forward(movieRequestsRouter.routes.get),
    retry: forward(movieRequestsRouter.routes.retry),
    checkUpgrade: forward(movieRequestsRouter.routes.checkUpgrade),
    withdraw: forward(movieRequestsRouter.routes.withdraw),
    searchReleases: forward(movieRequestsRouter.routes.searchReleases),
    selectRelease: forward(movieRequestsRouter.routes.selectRelease),
  }),
  auth: t.router({
    me: forward(authRouter.routes.me),
  }),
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
    transcriptStatus: forward(libraryRouter.routes.transcriptStatus),
    requestTranscription: forward(libraryRouter.routes.requestTranscription),
    searchReleases: forward(libraryRouter.routes.searchReleases),
    createManifestationFromSearch: forward(libraryRouter.routes.createManifestationFromSearch),
    rehydrate: forward(libraryRouter.routes.rehydrate),
    withdraw: forward(libraryRouter.routes.withdraw),
    delete: forward(libraryRouter.routes.delete),
    list: forward(libraryRouter.routes.list, {
      input: z.object({
        limit: z.number().int().positive().max(200).optional(),
        q: z.string().optional(),
        cursor: id.optional(),
      }),
      map: result => ({ ...result, items: result.items.map(freshArtwork) }),
    }),
    get: forward(libraryRouter.routes.get, {
      map: result => ({ ...result, book: freshArtwork(result.book) }),
    }),
  }),
});

export type AppRouter = typeof appRouter;
