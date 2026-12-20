import { RecoveryService } from "../media/recovery";
import {
  recoveryInventoryParamsSchema, recoveryInventorySchema, recoveryPreviewParamsSchema, recoveryPreviewSchema,
  recoveryOperationParamsSchema, recoveryOperationSchema, recoveryRecoverParamsSchema, recoveryRecoverSchema,
} from "../media/recovery-types";
import { defineMethod, defineRouter } from "./framework";
import type { RpcContext } from "./shared";

export type RecoveryStores = ConstructorParameters<typeof RecoveryService>[0];

/** Standalone: parent composition wires this router; no scheduler or registry side effects. */
export const recoveryRouter = defineRouter({
  inventory: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Inspect a bounded page of owned movie/TV recovery evidence without changing intent or files.",
    paramsSchema: recoveryInventoryParamsSchema, resultSchema: recoveryInventorySchema,
    handler: (ctx: RpcContext<RecoveryStores>, params) => new RecoveryService(ctx.repo,ctx.itemServices).inventory(params),
  }),
  preview: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Preview at most 20 namespaced recovery targets; missing mounts block recovery.",
    paramsSchema: recoveryPreviewParamsSchema, resultSchema: recoveryPreviewSchema,
    handler: (ctx: RpcContext<RecoveryStores>, params) => new RecoveryService(ctx.repo,ctx.itemServices).preview(params),
  }),
  operation: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Read the exact submitted recovery batch and committed receipts by ID, or the latest submitted batch.",
    paramsSchema: recoveryOperationParamsSchema, resultSchema: recoveryOperationSchema,
    handler: (ctx: RpcContext<RecoveryStores>, params) => new RecoveryService(ctx.repo,ctx.itemServices).operation(params),
  }),
  recover: defineMethod({
    auth: "admin",
    summary: "Explicitly revalidate recovery: add missing view links or enqueue supported acquisition through the outbox.",
    paramsSchema: recoveryRecoverParamsSchema, resultSchema: recoveryRecoverSchema,
    handler: (ctx: RpcContext<RecoveryStores>, params) => new RecoveryService(ctx.repo,ctx.itemServices).recover(params),
  }),
});
