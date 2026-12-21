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

export const publicQuery = Object.freeze({ auth: "public", readOnly: true } as const);
export const publicMutation = Object.freeze({ auth: "public", readOnly: false } as const);
export const userQuery = Object.freeze({ auth: "user", readOnly: true } as const);
export const userMutation = Object.freeze({ auth: "user", readOnly: false } as const);
export const adminQuery = Object.freeze({ auth: "admin", readOnly: true } as const);
export const adminMutation = Object.freeze({ auth: "admin", readOnly: false } as const);

type RpcAccessPolicy = { auth: RpcAuthLevel; readOnly: boolean };
export type RpcMethodDefinition<TParams = unknown, TResult = unknown> = Readonly<RpcAccessPolicy & {
  kind: "method";
  summary: string;
  paramsSchema: ZodType<TParams>;
  resultSchema: ZodType<TResult>;
}>;

export interface RpcRouterDefinition<
  TRoutes extends Record<string, RpcNode> = Record<string, RpcNode>,
> {
  kind: "router";
  routes: TRoutes;
}

export type RpcNode = RpcMethodDefinition<any, any> | RpcRouterDefinition;

// Preserve the literal operation kind and both concrete schemas for typed transports.
export function defineMethod<const A extends RpcAccessPolicy, P extends ZodType, R extends ZodType>(
  access: A, summary: string, paramsSchema: P, resultSchema: R,
) {
  if ("handler" in access) throw new Error("RPC declarations cannot contain handlers");
  return Object.freeze({ ...access, kind: "method" as const, summary, paramsSchema, resultSchema });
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
  return parseSchema(method.paramsSchema, rawParams, -32602, "Invalid params");
}

export function parseMethodResult<TResult>(
  method: RpcMethodDefinition<any, TResult>,
  rawResult: unknown,
): TResult {
  return parseSchema(method.resultSchema, rawResult, -32603, "Invalid result");
}

function parseSchema<T>(schema: ZodType<T>, raw: unknown, code: number, fallback: string): T {
  try {
    return schema.parse(raw);
  } catch (error) {
    if (error instanceof ZodError) {
      const issue = error.issues[0];
      throw new RpcError(code, issue?.message || fallback, {
        issues: error.issues.map((entry) => ({
          path: entry.path.join("."),
          message: entry.message,
        })),
      });
    }
    throw error;
  }
}
