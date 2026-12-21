import { defineMethod, defineRouter } from "./framework";
import { tvRetentionAuditSchema, tvRetentionPreviewParamsSchema, tvRetentionPreviewSchema, tvRetentionSeasonSchema,
  tvRetentionEvictParamsSchema, tvRetentionEvictResultSchema } from "../media/tv-retention-types";

export const tvRetentionRouter = defineRouter({
  audit: defineMethod({ auth: "admin", readOnly: true, paramsSchema: tvRetentionSeasonSchema, resultSchema: tvRetentionAuditSchema,
    summary: "Read-only whole-season TV retention audit; exact episode identities, global history, owned bytes and seed guards.",
  }),
  preview: defineMethod({ auth: "admin", readOnly: true, paramsSchema: tvRetentionPreviewParamsSchema, resultSchema: tvRetentionPreviewSchema,
    summary: "Preview at most three complete TV seasons; never delete files, change intent or queue work.",
  }),
  evict: defineMethod({ auth: "admin", paramsSchema: tvRetentionEvictParamsSchema, resultSchema: tvRetentionEvictResultSchema,
    summary: "Explicitly queue a fully verified single-season whole-target eviction; multi-season and partial-season removal is blocked.",
  }),
});
