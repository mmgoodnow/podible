import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { tvRetentionAuditSchema, tvRetentionPreviewParamsSchema, tvRetentionPreviewSchema, tvRetentionSeasonSchema,
  tvRetentionEvictParamsSchema, tvRetentionEvictResultSchema } from "../media/tv-retention-types";

export const tvRetentionRouter = defineRouter({
  audit: defineMethod(adminQuery,
    "Read-only whole-season TV retention audit; exact episode identities, global history, owned bytes and seed guards.",
    tvRetentionSeasonSchema, tvRetentionAuditSchema),
  preview: defineMethod(adminQuery,
    "Preview at most three complete TV seasons; never delete files, change intent or queue work.",
    tvRetentionPreviewParamsSchema, tvRetentionPreviewSchema),
  evict: defineMethod(adminMutation,
    "Explicitly queue a fully verified single-season whole-target eviction; multi-season and partial-season removal is blocked.",
    tvRetentionEvictParamsSchema, tvRetentionEvictResultSchema),
});
