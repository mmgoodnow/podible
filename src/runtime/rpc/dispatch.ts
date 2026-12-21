import type { Database } from "bun:sqlite";
import { familyIdentity } from "@podible/application/formats";
import { requireCatalogHost } from "../family-host";
import type { JobStore } from "../../db/job-store";
import { identity } from "../persistence/accounts";
import { startJobs } from "../persistence/jobs";
import { currentProfile } from "../../application/profile";
import type { SessionWithUserRow } from "../../app-types";
import { resolveSessionFromRequest } from "../../auth";
import type { RpcDispatcher } from "../../http/rpc-context";
import { jsonMethods, webBookMethods } from "../../rpc/contracts";
import {
  parseMethodParams, parseMethodResult, validMutationOrigin, type RpcMethodDefinition,
} from "../../rpc/framework";
import { RpcError } from "../../rpc/shared";
import type { AcquisitionTransferScope } from "../acquisition-transfer-contracts";
import type { Binding, DispatchActor, RpcServices } from "./binding";
import { rpcInvoker } from "./invoker";
import { bindStreams } from "./streams";
import { bindings as adminWeb } from "./admin-web";
import { bindings as agent } from "./agent";
import { bindings as auth, profileFields } from "./auth";
import { bindings as bookWeb } from "./book-web";
import { bindings as catalog } from "./catalog";
import { bindings as crossSeed } from "./cross-seed";
import { bindings as downloads } from "./downloads";
import { bindings as imports } from "./import";
import { bindings as indexerFeeds } from "./indexer-feeds";
import { bindings as issues } from "./issues";
import { bindings as items } from "./items";
import { bindings as jobRoutes } from "./jobs";
import { bindings as library } from "./library";
import { bindings as movieDualWrite } from "./movie-dual-write";
import { bindings as movieShadow } from "./movie-shadow";
import { bindings as movies } from "./movies";
import { bindings as notifications } from "./notifications";
import { bindings as openlibrary } from "./openlibrary";
import { bindings as recovery } from "./recovery";
import { bindings as retention } from "./retention";
import { bindings as search } from "./search";
import { bindings as settings } from "./settings";
import { bindings as stewardship } from "./stewardship";
import { bindings as system } from "./system";
import { bindings as torrentRetirement } from "./torrent-retirement";
import { bindings as transferMetrics } from "./transfer-metrics";
import { bindings as tv } from "./tv";
import { bindings as tvRetention } from "./tv-retention";
import { bindings as tvShadow } from "./tv-shadow";

export type RpcProviders = {
  "admin-web"?: Parameters<typeof adminWeb>[3];
  catalog?: Parameters<typeof catalog>[3];
  retention?: Parameters<typeof retention>[2];
  stewardship?: Parameters<typeof stewardship>[2];
  "torrent-retirement"?: Parameters<typeof torrentRetirement>[2];
  tv?: Parameters<typeof tv>[2];
  "tv-retention"?: Parameters<typeof tvRetention>[2];
};

const help = Object.freeze(Object.keys(jsonMethods).sort().map(name => {
  const { auth, readOnly, summary } = jsonMethods[name];
  return Object.freeze({ name, auth, readOnly, description: summary });
}));

function registry(db: Database, jobs: JobStore, services: RpcServices, providers: RpcProviders) {
  const { bookTorrentClient, itemServices, movieServices, startTime } = services;
  const bindings = [
    ...auth(db, jobs, help),
    ...agent(db, jobs),
    ...bookWeb(db, jobs),
    ...crossSeed(db, jobs, movieServices),
    ...downloads(db, jobs, bookTorrentClient),
    ...imports(db, jobs),
    ...indexerFeeds(db, jobs),
    ...issues(db, jobs),
    ...items(db, jobs, itemServices),
    ...jobRoutes(db, jobs),
    ...library(db, jobs, bookTorrentClient, itemServices),
    ...movieDualWrite(db, jobs, itemServices),
    ...movieShadow(db, jobs),
    ...movies(db, jobs, movieServices, itemServices),
    ...notifications(db, jobs),
    ...openlibrary(db, jobs),
    ...recovery(db, jobs, itemServices),
    ...search(db, jobs),
    ...settings(db, jobs),
    ...system(db, jobs, startTime),
    ...transferMetrics(db, jobs),
    ...tvShadow(db, jobs),
    ...adminWeb(db, jobs, bookTorrentClient, providers["admin-web"]),
    ...catalog(db, jobs, movieServices, providers.catalog, itemServices),
    ...retention(db, jobs, providers.retention),
    ...stewardship(db, jobs, providers.stewardship),
    ...torrentRetirement(db, jobs, providers["torrent-retirement"]),
    ...tv(db, jobs, providers.tv, itemServices),
    ...tvRetention(db, jobs, providers["tv-retention"]),
  ];
  const byMethod = new Map<RpcMethodDefinition, Binding>();
  for (const binding of bindings) {
    if (byMethod.has(binding.method)) throw new Error("Duplicate RPC operation binding");
    if (typeof binding.operation !== "function" || typeof binding.select !== "function")
      throw new Error("Incomplete RPC operation binding");
    byMethod.set(binding.method, binding);
  }
  const entries = new Map<RpcMethodDefinition, { name: string; binding: Binding }>();
  for (const methods of [jsonMethods, webBookMethods]) {
    for (const [name, method] of Object.entries(methods)) {
      if (entries.has(method)) throw new Error("Duplicate RPC declaration: " + name);
      const binding = byMethod.get(method);
      if (!binding) throw new Error("Missing RPC operation: " + name);
      entries.set(method, { name, binding });
    }
  }
  if (entries.size !== byMethod.size) throw new Error("Unregistered RPC operation");
  return entries;
}

function actorFor(request: Request, session: SessionWithUserRow | null): DispatchActor {
  const url = new URL(request.url);
  const proto = request.headers.get("x-forwarded-proto")?.split(",")[0].trim();
  const origin = proto === "http" || proto === "https" ? proto + "://" + url.host : url.origin;
  const fields = session && profileFields(session);
  const id = session?.id;
  function profileData() {
    if (!fields) throw new RpcError(-32001, "Unauthorized");
    return fields;
  }
  return {
    userId: session?.user_id ?? null, isAdmin: session?.is_admin === 1,
    origin, requestOrigin: url.origin,
    profile: () => currentProfile(profileData()),
    profileFields: profileData,
    sessionId() {
      if (id === undefined) throw new RpcError(-32001, "Unauthorized");
      return id;
    },
  };
}

// HTTP shares its already-started job lifecycle. Standalone RPC starts one here.
export function createRpcDispatcher(db: Database, services: RpcServices, providers: RpcProviders = {},
  started = startJobs(db)): RpcDispatcher {
  requireCatalogHost(services.itemServices);
  const jobs = services.itemServices ? started.forFamilies(services.itemServices.registrations.map(familyIdentity)) : started;
  const entries = registry(db, jobs, services, providers);
  const streams = bindStreams(db, jobs, services.acquisitionEvents, services.acquisitionTransmission,
    services.bookTorrentClient, services.itemServices);
  const accounts = identity(db);
  const findSession = accounts.getSessionByTokenHash.bind(accounts);
  return function forRequest(request: Request) {
    const authenticate = () => resolveSessionFromRequest(request, findSession);

    async function execute<P, R>(
      method: RpcMethodDefinition<P, R>, params: Record<string, unknown>, path?: string,
    ): Promise<R> {
      const entry = entries.get(method);
      if (!entry || (path !== undefined && entry.name !== path) || (!method.readOnly && request.method !== "POST"))
        throw new RpcError(-32601, "Method not found");
      const session = authenticate();
      if (method.auth !== "public" && !session) throw new RpcError(-32001, "Unauthorized");
      if (method.auth === "admin" && session?.is_admin !== 1) throw new RpcError(-32003, "Forbidden");
      if (!method.readOnly && !validMutationOrigin(request))
        throw new RpcError(-32003, "Cross-origin mutation rejected");
      const parsed = parseMethodParams(method, params);
      const actor = actorFor(request, session);
      const { operation, select } = entry.binding;
      const { dependencies, input, present } = select(actor, parsed);
      const result = await rpcInvoker.invoke(entry.name, operation, dependencies, input, actor.userId);
      // A provider read may outlive the session that authorized its projection.
      if (method.readOnly && method.auth !== "public" && session) {
        const current = authenticate();
        if (!current || current.id !== session.id || current.user_id !== session.user_id ||
            current.kind !== session.kind || current.is_admin !== session.is_admin)
          throw new RpcError(-32001, "Unauthorized");
      }
      return parseMethodResult(method, present ? present(result) : result);
    }

    return Object.freeze({
      execute,
      changes(signal = request.signal) {
        const session = authenticate();
        return session ? streams.changes(session, signal) : "signed-out" as const;
      },
      transfer(input: AcquisitionTransferScope, signal = request.signal) {
        const session = authenticate();
        return session ? streams.transfer(session, input, signal) : "signed-out" as const;
      },
    });
  };
}
