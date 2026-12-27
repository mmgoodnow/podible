import type { Database } from "bun:sqlite";
import { defaultSettings } from "@podible/application/settings";
import { bindLibraryRefresh } from "./application/library-refresh";
import { bindPlexSelection } from "./application/plex-selection";
import { receiveRelease, type ReleaseIntake } from "./application/release-intake";
import { identity, settings } from "./runtime/persistence/accounts";
import { bookDelivery } from "./runtime/persistence/book-delivery";
import { assets, catalog, chapters } from "./runtime/persistence/books";
import { itemJobs, operations, openLibraryStore } from "./runtime/persistence/operations";
import { activityReads } from "./runtime/persistence/queries";
import { releaseInbox, transferMetrics } from "./runtime/persistence/transfers";
import { Hono } from "hono";
import { HTTPException } from "hono/http-exception";

import { BUILD_INFO, type BuildInfo } from "./build-info";

import { bindAssetIndex, bindStream, bindChapters, bindTranscript, bindEbook } from "./http/asset-actions";
import { createAdminRoutes } from "./http/admin-routes";
import {
  createAssetsIndexRoutes,
  createChaptersRoutes,
  createCoverRoutes,
  createEbookRoutes,
  createStreamRoutes,
  createTranscriptsRoutes,
} from "./http/asset-routes";
import {
  createAppAuthRoutes,
  createLoginRoutes,
  createLogoutRoutes,
} from "./http/auth-routes";
import { bindBrowserLogin, bindAppLogin, bindLogout } from "./http/support";
import { bindFeed, createFeedRoutes } from "./http/feed-routes";
import {
  createRequestContextMiddleware,
  type HttpEnv,
} from "./http/middleware";
import { createRpcRoutes } from "./http/rpc-routes";
import { createTrpcRoutes } from "./http/trpc-routes";
import { createSpaRoutes } from "./http/spa-routes";
import { createActivityRoutes } from "./http/activity-routes";
import { bindMetrics, createMetricsRoutes } from "./http/metrics-routes";
import { createAutobrrRoutes } from "./http/autobrr-routes";
import { AUTOBRR_WEBHOOK_PATH, parseAutobrrRelease, type AutobrrConfig } from "./media/autobrr";
import { acceptFeed } from "./runtime/persistence/engine-intake";
import { createRpcDispatcher, type RpcProviders } from "./runtime/rpc/dispatch";
import { viewerIdentity } from "./runtime/rpc/viewer";
import type { RpcServices } from "./runtime/rpc/binding";
import { AcquisitionEvents } from "./runtime/acquisition-events";
import { linkedFamilies } from "./media/formats";
import { familyIdentity } from "@podible/application/formats";
import { bindCatalogs } from "./runtime/family-host";
import type { Registration } from "@podible/engine/values/family";

export function createPodibleFetchHandler(
  db: Database,
  startTime: number,
  buildInfo: BuildInfo | null = BUILD_INFO,
  dependencies: Omit<RpcServices, "startTime" | "itemServices"> & {
    families?: typeof linkedFamilies;
    lifecycleReaders?: readonly Registration[];
    metricsTokenDigestPath?: string;
    autobrr?: AutobrrConfig;
    rpcProviders?: RpcProviders;
  } = {},
): (request: Request) => Promise<Response> {
  if ("itemServices" in dependencies) throw Error("Expected a static family registration");
  const { families = linkedFamilies } = dependencies;
  const itemServices = bindCatalogs(families, dependencies.lifecycleReaders);
  const app = new Hono<HttpEnv>();

  const jobs = openLibraryStore(db, undefined, [...itemServices.registrations.map(familyIdentity),
    ...itemServices.lifecycle?.map(entry => entry.identity) ?? []]);
  const accounts = identity(db);
  const config = settings(db);
  const transaction = jobs.transaction.bind(jobs);
  const schedule = jobs.schedule.bind(jobs);
  const refresh = bindLibraryRefresh({ transaction, schedule, listJobsByType: jobs.listJobsByType.bind(jobs) });
  const getJsonState = config.getJsonState.bind(config);
  const plex = {
    transaction, getJsonState,
    readSettings: config.readSettings.bind(config),
    setJsonState: config.setJsonState.bind(config),
    selectPlexMachine: config.selectPlexMachine.bind(config),
  };
  app.use("*", createRequestContextMiddleware({ identity: {
    getSessionByTokenHash: accounts.getSessionByTokenHash.bind(accounts),
    touchSessionWithoutWaiting: accounts.touchSessionWithoutWaiting.bind(accounts),
  } }));
  const { movieServices, bookTorrentClient, acquisitionTransmission, rpcProviders } = dependencies;
  const forRequest = createRpcDispatcher(db, {
    startTime, itemServices, movieServices, bookTorrentClient, acquisitionTransmission,
    acquisitionEvents: dependencies.acquisitionEvents ?? new AcquisitionEvents(),
  }, rpcProviders, jobs);

  const spa = createSpaRoutes();
  for (const route of [
    "/",
    "/library",
    "/add",
    "/book/:bookId",
    "/series",
    "/author",
    "/movies",
    "/movies/:id",
    "/requests",
    "/requests/:id",
    "/tv/:id",
    "/tv/requests/:id",
    "/tv/library/:id",
    "/movie-shadow",
    "/movie-shadow/:id",
    "/movie-dual-write",
    "/tv-sync",
    "/retention",
    "/recovery",
    "/stewardship",
    "/tv-retention",
    "/settings",
    "/users",
    "/ops",
    "/ops/releases",
    "/login",
    "/login/plex/loading",
    "/login/plex/result",
  ]) {
    app.get(route, (c) => spa.fetch(c.req.raw));
    if (route !== "/") app.get(`${route}/`, (c) => spa.fetch(c.req.raw));
  }
  app.route("/login", createLoginRoutes(bindBrowserLogin(db, transaction)));
  app.route("/logout", createLogoutRoutes(bindLogout(accounts.deleteSession.bind(accounts))));
  app.route("/auth/app", createAppAuthRoutes(bindAppLogin({ identity: {
    deleteExpiredAppLoginAttempts: accounts.deleteExpiredAppLoginAttempts.bind(accounts),
    getAppLoginAttempt: accounts.getAppLoginAttempt.bind(accounts),
    createAuthCode: accounts.createAuthCode.bind(accounts),
  } })));
  app.route("/activity", createActivityRoutes(refresh));
  app.route("/admin", createAdminRoutes(refresh, () => bindPlexSelection(plex), startTime, buildInfo));
  app.route("/rpc", createRpcRoutes(forRequest));
  app.route("/api/trpc", createTrpcRoutes(forRequest));

  const metrics = transferMetrics(db, jobs);
  const activity = activityReads(db);
  const queue = operations(db);
  app.route("/metrics", createMetricsRoutes(bindMetrics({
    getJsonState,
    transferMetrics: {
      scrapeSnapshot: metrics.scrapeSnapshot.bind(metrics),
      publishedCounts: metrics.publishedCounts.bind(metrics),
    },
    activityReads: { decisionCounts: activity.decisionCounts.bind(activity) },
    operations: { queueAgeSeconds: queue.queueAgeSeconds.bind(queue) },
  }), dependencies.metricsTokenDigestPath));
  const { autobrr } = dependencies;
  if (autobrr) {
    const inbox = releaseInbox(db);
    const intake: ReleaseIntake<NonNullable<ReturnType<typeof parseAutobrrRelease>>["result"]> = {
      validate: body => parseAutobrrRelease(autobrr, body),
      transaction,
      ensureFeed: (...args) => { inbox.ensureFeed(...args); },
      ingest: inbox.ingest.bind(inbox),
      match: (...args) => acceptFeed(db,{ schedule }, ...args),
    };
    app.route(AUTOBRR_WEBHOOK_PATH, createAutobrrRoutes(autobrr.authorization, body => receiveRelease(intake, body)));
  }

  const books = catalog(db, jobs);
  const delivery = bookDelivery(db, assets(db, jobs), () => viewerIdentity(itemServices, "book"));
  const analysis = chapters(db);
  const usage = itemJobs(db, jobs).store;
  const accessed = usage.accessed.bind(usage);
  const getBookRow = books.getBookRow.bind(books);
  const { getAssetFiles, listAssetsByBook } = delivery;
  const playback = {
    assets: { getManifestationWithContainers: delivery.recording },
    chapters: { transcript: analysis.transcript.bind(analysis), analysis: analysis.analysis.bind(analysis) },
  };
  app.route("/app", spa);
  app.route("/web-assets", spa);
  app.route("/assets", createAssetsIndexRoutes(bindAssetIndex({ assets: { listAssetsByBook, getAssetFiles } })));
  app.route("/stream", createStreamRoutes(bindStream(playback, getBookRow, accessed)));
  app.route("/chapters", createChaptersRoutes(bindChapters(playback)));
  app.route("/transcripts", createTranscriptsRoutes(bindTranscript(playback)));
  app.route("/covers", createCoverRoutes({ catalog: { getBookRow } }));
  app.route("/ebook", createEbookRoutes(bindEbook(delivery.ebook, accessed)));
  app.route("/", createFeedRoutes(bindFeed(() => {
    let batch: ReturnType<typeof delivery.editions>;
    const editions = (id: number) => batch.get(id)!;
    const rows = books.listAllBooks(ids => {
      batch = delivery.editions(ids);
      return { editions };
    });
    return {
      catalog: { getBookRow, listAllBooks: () => rows },
      assets: { editions, getAssetFiles },
    };
  }, () => {
    const { title, author } = (config.readSettings() ?? defaultSettings()).feed;
    return { title, author };
  })));

  app.onError((error, c) => {
    if (error instanceof HTTPException) {
      return error.getResponse();
    }
    console.error(error);
    return c.json({ error: "Internal server error" }, 500);
  });

  return async (request: Request) => app.fetch(request);
}
