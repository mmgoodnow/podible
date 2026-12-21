import { hashSessionToken } from "../../src/auth";
import type { TestStores } from "./stores";
import type { RpcServices } from "../../src/runtime/rpc/binding";
import { createRpcDispatcher, type RpcProviders } from "../../src/runtime/rpc/dispatch";

export type RpcOptions = Partial<RpcServices> & { providers?: RpcProviders; request?: Request };

export function rpcToken(repo: TestStores, actor: number | "admin" | "reader") {
  const token = crypto.randomUUID();
  const userId = typeof actor === "number" ? actor : repo.identity.upsertUser({
    provider: "local", providerUserId: "rpc-fixture-" + actor, username: actor, isAdmin: actor === "admin",
  }).id;
  repo.identity.createSession(userId, hashSessionToken(token), null, "browser");
  return token;
}

export function rpcContext(repo: TestStores, token?: string, options: RpcOptions = {}) {
  const { request = new Request("https://podible.invalid/rpc", { method: "POST" }), providers, ...services } = options;
  if (token) request.headers.set("authorization", "Bearer " + token);
  // Match HTTP startup's shared job authority, including its write fence.
  return createRpcDispatcher(repo.db, { startTime: Date.now(), ...services }, providers, repo.jobs)(request);
}
