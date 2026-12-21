import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import {
  retentionAuditParamsSchema, retentionResourceDetailSchema,
  retentionStatusParamsSchema, retentionStatusSchema,
} from "../media/retention-service";
import {
  retentionPreviewParamsSchema, retentionPreviewSchema,
  retentionEvictParamsSchema, retentionEvictResultSchema,
} from "../media/retention-policy-types";

export const retentionRouter = defineRouter({
  status: defineMethod(adminQuery, "Inspect owned movie retention facts; audit-only, without changing lifecycle intent.",
    retentionStatusParamsSchema, retentionStatusSchema),
  audit: defineMethod(adminQuery,
    "Audit server-observed canonical movie objects; never deletes or marks a resource evicted.",
    retentionAuditParamsSchema, retentionResourceDetailSchema),
  preview: defineMethod(adminQuery,
    "Observe disk pressure and preview eligible owned movie evictions without changing intent or files.",
    retentionPreviewParamsSchema, retentionPreviewSchema),
  evict: defineMethod(adminMutation,
    "Revalidate a movie eviction and atomically record its intent and durable cleanup job; retain seed data.",
    retentionEvictParamsSchema, retentionEvictResultSchema),
});
