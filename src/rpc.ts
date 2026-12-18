import { adminRouter } from "./rpc/admin-router";
import { agentRouter } from "./rpc/agent-router";
import { authRouter, createHelpMethod } from "./rpc/auth-router";
import { downloadsRouter } from "./rpc/downloads-router";
import { defineRouter, executeMethod, flattenRouter, validMutationOrigin, type RpcMethodDefinition } from "./rpc/framework";
import { importRouter } from "./rpc/import-router";
import { issuesRouter } from "./rpc/issues-router";
import { jobsRouter } from "./rpc/jobs-router";
import { itemsRouter } from "./rpc/items-router";
import { libraryRouter, releasesRouter } from "./rpc/library-router";
import { openLibraryRouter } from "./rpc/openlibrary-router";
import { settingsRouter } from "./rpc/settings-router";
import {
  RpcError,
  parseRequest,
  type RpcAuthLevel,
  type RpcContext,
  type RpcDispatchOptions,
  type RpcFailure,
  type RpcId,
  type RpcSuccess,
} from "./rpc/shared";
import { searchRouter, snatchRouter } from "./rpc/search-router";
import { systemRouter } from "./rpc/system-router";
import { moviesRouter, movieRequestsRouter } from "./rpc/movies-router";
import { movieShadowRouter } from "./rpc/movie-shadow-router";
import { movieDualWriteRouter } from "./rpc/movie-dual-write-router";
import { indexerFeedsRouter } from "./rpc/indexer-feeds-router";
import { tvShadowRouter } from "./rpc/tv-shadow-router";
import { retentionRouter } from "./rpc/retention-router";
import { tvRouter } from "./rpc/tv-router";
import { adminWebRouter } from "./rpc/admin-web-router";
import { recoveryRouter } from "./rpc/recovery-router";
import { catalogRouter } from "./rpc/catalog-router";
import { stewardshipRouter } from "./rpc/stewardship-router";
import { crossSeedRouter } from "./rpc/cross-seed-router";
import { transferMetricsRouter } from "./rpc/transfer-metrics-router";
import { tvRetentionRouter } from "./rpc/tv-retention-router";
import { torrentRetirementRouter } from "./rpc/torrent-retirement-router";
import { notificationsRouter } from "./rpc/notifications-router";

function response(payload: RpcSuccess | RpcFailure): Response {
  return new Response(JSON.stringify(payload, null, 2), {
    status: 200,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
    },
  });
}

function success(id: RpcId, result: unknown): Response {
  return response({
    jsonrpc: "2.0",
    id,
    result,
  });
}

function failure(id: RpcId, code: number, message: string, data?: unknown): Response {
  return response({
    jsonrpc: "2.0",
    id,
    error: { code, message, ...(data === undefined ? {} : { data }) },
  });
}

let methodsByName: Record<string, RpcMethodDefinition<any>> = {};
const rootRouter = defineRouter({
  help: createHelpMethod(() => methodsByName),
  auth: authRouter,
  notifications: notificationsRouter,
  system: systemRouter,
  openlibrary: openLibraryRouter,
  library: libraryRouter,
  releases: releasesRouter,
  settings: settingsRouter,
  search: searchRouter,
  snatch: snatchRouter,
  downloads: downloadsRouter,
  jobs: jobsRouter,
  items: itemsRouter,
  import: importRouter,
  agent: agentRouter,
  admin: adminRouter,
  movies: moviesRouter,
  issues: issuesRouter,
  requests: movieRequestsRouter,
  movieShadow: movieShadowRouter,
  movieDualWrite: movieDualWriteRouter,
  indexerFeeds: indexerFeedsRouter,
  tvShadow: tvShadowRouter,
  retention: retentionRouter,
  recovery: recoveryRouter,
  stewardship: stewardshipRouter,
  crossSeed: crossSeedRouter,
  transferMetrics: transferMetricsRouter,
  tvRetention: tvRetentionRouter,
  torrentRetirement: torrentRetirementRouter,
  catalog: catalogRouter,
  tv: tvRouter,
  adminWeb: adminWebRouter,
});
methodsByName = flattenRouter(rootRouter);

function hasRpcAccess(level: RpcAuthLevel, session: RpcContext["session"]): boolean {
  if (level === "public") return true;
  if (!session) return false;
  if (level === "user") return true;
  return session.is_admin === 1;
}

async function dispatchRpcMethod(
  methodName: string,
  params: Record<string, unknown>,
  ctx: RpcContext,
  options: RpcDispatchOptions = {}
): Promise<Response> {
  const id = options.id ?? null;
  try {
    const method = methodsByName[methodName];
    if (!method || (options.readOnly && !method.readOnly)) {
      throw new RpcError(-32601, "Method not found");
    }
    if (!hasRpcAccess(method.auth, ctx.session)) {
      throw new RpcError(ctx.session ? -32003 : -32001, ctx.session ? "Forbidden" : "Unauthorized");
    }
    if (!method.readOnly && !validMutationOrigin(ctx.request))
      throw new RpcError(-32003, "Cross-origin mutation rejected");
    const result = await executeMethod(method, ctx, params);
    return success(id, result);
  } catch (error) {
    if (error instanceof RpcError) {
      return failure(id, error.code, error.message, error.data);
    }
    const message = (error as Error).message;
    return failure(id, -32000, message || "Application error", { message });
  }
}

export async function handleRpcRequest(request: Request, ctx: RpcContext): Promise<Response> {
  let parsed: ReturnType<typeof parseRequest> | null = null;
  try {
    const body = await request.text();
    const payload = JSON.parse(body);
    parsed = parseRequest(payload);
  } catch (error) {
    if (error instanceof SyntaxError) {
      return failure(null, -32700, "Parse error");
    }
    if (error instanceof RpcError) {
      return failure(parsed?.id ?? null, error.code, error.message, error.data);
    }
    return failure(null, -32603, "Internal error");
  }

  return dispatchRpcMethod(parsed.method, parsed.params ?? {}, ctx, { id: parsed.id });
}

export async function handleRpcMethod(
  methodName: string,
  params: Record<string, unknown>,
  ctx: RpcContext,
  options: RpcDispatchOptions = {}
): Promise<Response> {
  if (typeof methodName !== "string" || !methodName.trim()) {
    return failure(options.id ?? null, -32600, "Invalid Request");
  }
  if (!params || typeof params !== "object" || Array.isArray(params)) {
    return failure(options.id ?? null, -32600, "params must be an object");
  }
  return dispatchRpcMethod(methodName, params, ctx, options);
}

export { RpcError };
