import { defineMethod, defineRouter, adminQuery } from "./framework";
import { retirementGetParamsSchema, retirementIntentViewSchema, retirementPreviewParamsSchema, retirementPreviewSchema } from "../media/torrent-retirement-types";

export const torrentRetirementRouter = defineRouter({
  preview: defineMethod(adminQuery,
    "Preview narrow orphan-only retirement evidence, configuration and consumer blockers; never removes records.",
    retirementPreviewParamsSchema, retirementPreviewSchema),
  get: defineMethod(adminQuery,
    "Read durable record-only retirement intent without raw daemon identity, paths or tracker data.",
    retirementGetParamsSchema, retirementIntentViewSchema),
});
