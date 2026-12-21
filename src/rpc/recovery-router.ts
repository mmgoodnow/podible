import {
  recoveryInventoryParamsSchema, recoveryInventorySchema, recoveryPreviewParamsSchema, recoveryPreviewSchema,
  recoveryOperationParamsSchema, recoveryOperationSchema, recoveryRecoverParamsSchema, recoveryRecoverSchema,
} from "../media/recovery-types";
import { defineMethod, defineRouter } from "./framework";

export const recoveryRouter = defineRouter({
  inventory: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Inspect a bounded page of owned movie/TV recovery evidence without changing intent or files.",
    paramsSchema: recoveryInventoryParamsSchema, resultSchema: recoveryInventorySchema,
  }),
  preview: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Preview at most 20 namespaced recovery targets; missing mounts block recovery.",
    paramsSchema: recoveryPreviewParamsSchema, resultSchema: recoveryPreviewSchema,
  }),
  operation: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Read the exact submitted recovery batch and committed receipts by ID, or the latest submitted batch.",
    paramsSchema: recoveryOperationParamsSchema, resultSchema: recoveryOperationSchema,
  }),
  recover: defineMethod({
    auth: "admin",
    summary: "Explicitly revalidate recovery: add missing view links or enqueue supported acquisition through the outbox.",
    paramsSchema: recoveryRecoverParamsSchema, resultSchema: recoveryRecoverSchema,
  }),
});
