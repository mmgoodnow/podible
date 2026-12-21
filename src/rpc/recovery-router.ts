import {
  recoveryInventoryParamsSchema, recoveryInventorySchema, recoveryPreviewParamsSchema, recoveryPreviewSchema,
  recoveryOperationParamsSchema, recoveryOperationSchema, recoveryRecoverParamsSchema, recoveryRecoverSchema,
} from "../media/recovery-types";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";

export const recoveryRouter = defineRouter({
  inventory: defineMethod(adminQuery,
    "Inspect a bounded page of owned movie/TV recovery evidence without changing intent or files.",
    recoveryInventoryParamsSchema, recoveryInventorySchema),
  preview: defineMethod(adminQuery, "Preview at most 20 namespaced recovery targets; missing mounts block recovery.",
    recoveryPreviewParamsSchema, recoveryPreviewSchema),
  operation: defineMethod(adminQuery,
    "Read the exact submitted recovery batch and committed receipts by ID, or the latest submitted batch.",
    recoveryOperationParamsSchema, recoveryOperationSchema),
  recover: defineMethod(adminMutation,
    "Explicitly revalidate recovery: add missing view links or enqueue supported acquisition through the outbox.",
    recoveryRecoverParamsSchema, recoveryRecoverSchema),
});
