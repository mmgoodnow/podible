import { ZodError, type ZodType } from "zod";

import { RpcError, type RpcAuthLevel } from "./shared";

// The proxy must overwrite the protocol and preserve Host. Native clients
// may omit Origin, but conflicting browser evidence always fails closed.
export function validMutationOrigin(request: Request) {
  const external = new URL(request.url);
  const proto = request.headers.get("x-forwarded-proto");
  if (proto === "https" || proto === "http") external.protocol = proto+":";
  else if (proto !== null) return false;
  const origin = request.headers.get("origin");
  return (origin === null || origin === external.origin) && request.headers.get("sec-fetch-site") !== "cross-site";
}

type MethodConfig<P extends ZodType, R extends ZodType, A extends RpcAuthLevel, Read extends boolean> = {
  auth: A;
  readOnly?: Read;
  summary: string;
  paramsSchema: P;
  resultSchema: R;
};

export type RpcMethodDefinition<TParams = unknown, TResult = unknown> =
  Readonly<MethodConfig<ZodType<TParams>, ZodType<TResult>, RpcAuthLevel, boolean> & { kind: "method"; readOnly: boolean }>;

export interface RpcRouterDefinition<
  TRoutes extends Record<string, RpcNode> = Record<string, RpcNode>,
> {
  kind: "router";
  routes: TRoutes;
}

export type RpcNode = RpcMethodDefinition<any, any> | RpcRouterDefinition;

// Keep the declared access mode available to typed transports. Omission means a write.
export function defineMethod<P extends ZodType, R extends ZodType, const A extends RpcAuthLevel, const Read extends boolean = false>(
  config: MethodConfig<P, R, A, Read>,
): Readonly<MethodConfig<P, R, A, Read> & { kind: "method"; readOnly: Read }> {
  const { auth, summary, paramsSchema, resultSchema } = config;
  if ("handler" in config) throw new Error("RPC declarations cannot contain handlers");
  return Object.freeze({
    kind: "method" as const, auth, summary, paramsSchema, resultSchema,
    readOnly: (config.readOnly ?? false) as Read,
  });
}

export function defineRouter<const TRoutes extends Record<string, RpcNode>>(
  routes: TRoutes,
): RpcRouterDefinition<TRoutes> {
  return Object.freeze({ kind: "router", routes: Object.freeze(routes) });
}

export function flattenRouter(
  node: RpcNode,
  prefix = "",
): Record<string, RpcMethodDefinition<any, any>> {
  if (node.kind === "method") {
    if (!prefix) {
      throw new Error("Cannot flatten a method without a name");
    }
    return { [prefix]: node };
  }

  const flat: Record<string, RpcMethodDefinition<any, any>> = Object.create(null);
  for (const [name, child] of Object.entries(node.routes)) {
    if (!name || name.includes(".")) throw new Error("Invalid RPC path component: " + name);
    const nextPrefix = prefix ? `${prefix}.${name}` : name;
    Object.assign(flat, flattenRouter(child, nextPrefix));
  }
  return flat;
}

export function parseMethodParams<TParams>(
  method: RpcMethodDefinition<TParams>,
  rawParams: Record<string, unknown>,
): TParams {
  try {
    return method.paramsSchema.parse(rawParams);
  } catch (error) {
    if (error instanceof ZodError) {
      const issue = error.issues[0];
      throw new RpcError(-32602, issue?.message || "Invalid params", {
        issues: error.issues.map((entry) => ({
          path: entry.path.join("."),
          message: entry.message,
        })),
      });
    }
    throw error;
  }
}

export function parseMethodResult<TResult>(
  method: RpcMethodDefinition<any, TResult>,
  rawResult: unknown,
): TResult {
  try {
    return method.resultSchema.parse(rawResult);
  } catch (error) {
    if (error instanceof ZodError) {
      const issue = error.issues[0];
      throw new RpcError(-32603, issue?.message || "Invalid result", {
        issues: error.issues.map((entry) => ({
          path: entry.path.join("."),
          message: entry.message,
        })),
      });
    }
    throw error;
  }
}
