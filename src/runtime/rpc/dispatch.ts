import { currentProfile } from "../../application/profile";
import type { SessionWithUserRow } from "../../app-types";
import { resolveSessionFromRequest } from "../../auth";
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
import { bindings as jobs } from "./jobs";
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

const standard = [
  agent, bookWeb, crossSeed, downloads, imports, indexerFeeds, issues, items, jobs, library,
  movieDualWrite, movieShadow, movies, notifications, openlibrary, recovery, search, settings,
  system, transferMetrics, tvShadow,
];

// Only server composition satisfies all of the adapter inputs.
// No operation can request capabilities by key or import this assembly.
type ProviderBindings = {
  "admin-web": typeof adminWeb;
  "catalog": typeof catalog;
  "retention": typeof retention;
  "stewardship": typeof stewardship;
  "torrent-retirement": typeof torrentRetirement;
  "tv": typeof tv;
  "tv-retention": typeof tvRetention;
};
export type RpcProviders = { [K in keyof ProviderBindings]?: Parameters<ProviderBindings[K]>[2] };
type Factory = typeof standard[number] | ProviderBindings[keyof ProviderBindings] | typeof auth | typeof bindStreams;
type Sources = [Factory] extends [(source: infer S, ...args: any[]) => unknown] ? S : never;

const help = Object.freeze(Object.keys(jsonMethods).sort().map(name => {
  const { auth, readOnly, summary } = jsonMethods[name];
  return Object.freeze({ name, auth, readOnly, description: summary });
}));

function registry(source: Sources, services: RpcServices, providers: RpcProviders) {
  const bindings = [
    ...auth(source, services, help),
    ...standard.flatMap(factory => factory(source, services)),
    ...adminWeb(source, services, providers["admin-web"]),
    ...catalog(source, services, providers.catalog),
    ...retention(source, services, providers.retention),
    ...stewardship(source, services, providers.stewardship),
    ...torrentRetirement(source, services, providers["torrent-retirement"]),
    ...tv(source, services, providers.tv),
    ...tvRetention(source, services, providers["tv-retention"]),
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

export function createRpcDispatcher(source: Sources, services: RpcServices, providers: RpcProviders = {}) {
  const entries = registry(source, services, providers);
  const streams = bindStreams(source, services);
  const identity = source.identity;
  return function forRequest(request: Request) {
    const authenticate = () => resolveSessionFromRequest(request, hash => identity.getSessionByTokenHash(hash));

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

export type RpcDispatcher = ReturnType<typeof createRpcDispatcher>;
export type RpcContext = ReturnType<RpcDispatcher>;
