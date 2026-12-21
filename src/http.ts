import { Hono } from "hono";
import { HTTPException } from "hono/http-exception";

import { BUILD_INFO, type BuildInfo } from "./build-info";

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
import { createFeedRoutes } from "./http/feed-routes";
import {
  createRequestContextMiddleware,
  type HttpEnv,
} from "./http/middleware";
import { createRpcRoutes } from "./http/rpc-routes";
import { createTrpcRoutes } from "./http/trpc-routes";
import { createSpaRoutes } from "./http/spa-routes";
import { createActivityRoutes } from "./http/activity-routes";
import { createMetricsRoutes } from "./http/metrics-routes";
import { createAutobrrRoutes } from "./http/autobrr-routes";
import { AUTOBRR_WEBHOOK_PATH, type AutobrrConfig } from "./media/autobrr";
import { createRpcDispatcher, type RpcProviders } from "./runtime/rpc/dispatch";
import type { RpcServices } from "./runtime/rpc/binding";
import { AcquisitionEvents } from "./runtime/acquisition-events";
import { linkedFamilies } from "./media/formats";
import { bindCatalogs } from "./runtime/family-host";

type HttpStores = Parameters<typeof createRequestContextMiddleware>[0]
  & Parameters<typeof createLoginRoutes>[0]
  & Parameters<typeof createLogoutRoutes>[0]
  & Parameters<typeof createAppAuthRoutes>[0]
  & Parameters<typeof createActivityRoutes>[0]
  & Parameters<typeof createAdminRoutes>[0]
  & Parameters<typeof createRpcDispatcher>[0]
  & Parameters<typeof createMetricsRoutes>[0]
  & Parameters<typeof createAutobrrRoutes>[0]
  & Parameters<typeof createAssetsIndexRoutes>[0]
  & Parameters<typeof createStreamRoutes>[0]
  & Parameters<typeof createChaptersRoutes>[0]
  & Parameters<typeof createTranscriptsRoutes>[0]
  & Parameters<typeof createCoverRoutes>[0]
  & Parameters<typeof createEbookRoutes>[0]
  & Parameters<typeof createFeedRoutes>[0];

export function createPodibleFetchHandler(
  repo: HttpStores,
  startTime: number,
  buildInfo: BuildInfo | null = BUILD_INFO,
  dependencies: Omit<RpcServices, "startTime"> & {
    metricsTokenDigestPath?: string;
    autobrr?: AutobrrConfig;
    rpcProviders?: RpcProviders;
  } = {},
): (request: Request) => Promise<Response> {
  const app = new Hono<HttpEnv>();
  if (!dependencies.itemServices) {
    const {clients} = linkedFamilies;
    dependencies = {...dependencies,itemServices:{...bindCatalogs(linkedFamilies),
      ...clients && {client:{id:clients.client.id},discover:clients.indexer.search.bind(clients.indexer)}}};
  }

  app.use("*", createRequestContextMiddleware(repo));
  const { itemServices, movieServices, bookTorrentClient, acquisitionTransmission, rpcProviders } = dependencies;
  const forRequest = createRpcDispatcher(repo, {
    startTime, itemServices, movieServices, bookTorrentClient, acquisitionTransmission,
    acquisitionEvents: dependencies.acquisitionEvents ?? new AcquisitionEvents(),
  }, rpcProviders);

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
  app.route("/login", createLoginRoutes(repo));
  app.route("/logout", createLogoutRoutes(repo));
  app.route("/auth/app", createAppAuthRoutes(repo));
  app.route("/activity", createActivityRoutes(repo));
  app.route("/admin", createAdminRoutes(repo, startTime, buildInfo));
  app.route("/rpc", createRpcRoutes(forRequest));
  app.route("/api/trpc", createTrpcRoutes(forRequest));
  app.route("/metrics", createMetricsRoutes(repo, dependencies.metricsTokenDigestPath));
  if (dependencies.autobrr)
    app.route(AUTOBRR_WEBHOOK_PATH, createAutobrrRoutes(repo, dependencies.autobrr));
  app.route("/app", spa);
  app.route("/web-assets", spa);
  app.route("/assets", createAssetsIndexRoutes(repo));
  app.route("/stream", createStreamRoutes(repo));
  app.route("/chapters", createChaptersRoutes(repo));
  app.route("/transcripts", createTranscriptsRoutes(repo));
  app.route("/covers", createCoverRoutes(repo));
  app.route("/ebook", createEbookRoutes(repo));
  app.route("/", createFeedRoutes(repo));

  app.onError((error, c) => {
    if (error instanceof HTTPException) {
      return error.getResponse();
    }
    console.error(error);
    return c.json({ error: "Internal server error" }, 500);
  });

  return async (request: Request) => app.fetch(request);
}
