import type { RpcMethodDefinition } from "../rpc/framework";
import type { AcquisitionTransferSample, AcquisitionTransferScope } from "../runtime/acquisition-transfer-contracts";

export type RpcContext = Readonly<{
  execute<P, R>(method: RpcMethodDefinition<P, R>, params: Record<string, unknown>, path?: string): Promise<R>;
  changes(signal?: AbortSignal): "signed-out" | "unavailable" | AsyncIterable<{ type: "change" }>;
  transfer(input: AcquisitionTransferScope, signal?: AbortSignal):
    "signed-out" | "forbidden" | AsyncIterable<{ sample: AcquisitionTransferSample | null }>;
}>;

export type RpcDispatcher = (request: Request) => RpcContext;
