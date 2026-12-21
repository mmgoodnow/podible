import { defineMethod, defineRouter } from "./framework";
import {
  retentionAuditParamsSchema, retentionResourceDetailSchema,
  retentionStatusParamsSchema, retentionStatusSchema,
} from "../media/retention-service";
import {
  retentionPreviewParamsSchema, retentionPreviewSchema,
  retentionEvictParamsSchema, retentionEvictResultSchema,
} from "../media/retention-policy-types";

export const retentionRouter = defineRouter({
  status: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Inspect owned movie retention facts; audit-only, without changing lifecycle intent.",
    paramsSchema: retentionStatusParamsSchema, resultSchema: retentionStatusSchema,
  }),
  audit: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Audit server-observed canonical movie objects; never deletes or marks a resource evicted.",
    paramsSchema: retentionAuditParamsSchema, resultSchema: retentionResourceDetailSchema,
  }),
  preview: defineMethod({
    auth: "admin", readOnly: true,
    summary: "Observe disk pressure and preview eligible owned movie evictions without changing intent or files.",
    paramsSchema: retentionPreviewParamsSchema, resultSchema: retentionPreviewSchema,
  }),
  evict: defineMethod({
    auth: "admin",
    summary: "Revalidate a movie eviction and atomically record its intent and durable cleanup job; retain seed data.",
    paramsSchema: retentionEvictParamsSchema, resultSchema: retentionEvictResultSchema,
  }),
});
