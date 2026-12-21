import { z } from "zod";
import { ApplicationError as RpcError } from "../application/error";

export { RpcError };

export type RpcId = string | number | null;

export type RpcRequest = {
  jsonrpc: "2.0";
  id: RpcId;
  method: string;
  params?: Record<string, unknown>;
};

export type RpcErrorPayload = {
  code: number;
  message: string;
  data?: unknown;
};

export type RpcSuccess = {
  jsonrpc: "2.0";
  id: RpcId;
  result: unknown;
};

export type RpcFailure = {
  jsonrpc: "2.0";
  id: RpcId;
  error: RpcErrorPayload;
};

export type RpcAuthLevel = "public" | "user" | "admin";

export type RpcDispatchOptions = {
  id?: RpcId;
  readOnly?: boolean;
};

const rpcRequestSchema = z
  .object({
    jsonrpc: z.literal("2.0"),
    id: z.union([z.string(), z.number(), z.null()]),
    method: z.string().trim().min(1, "method must be a non-empty string"),
    params: z.record(z.string(), z.unknown()).optional(),
  })
  .strict();

export function parseRequest(raw: unknown): RpcRequest {
  if (Array.isArray(raw)) {
    throw new RpcError(-32600, "Batch requests are not supported");
  }
  const parsed = rpcRequestSchema.safeParse(raw);
  if (!parsed.success) {
    const issue = parsed.error.issues[0];
    throw new RpcError(-32600, issue?.message || "Invalid Request");
  }
  return {
    jsonrpc: "2.0",
    id: parsed.data.id,
    method: parsed.data.method,
    params: parsed.data.params ?? {},
  };
}
