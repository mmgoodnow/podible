import { defineMethod, defineRouter } from "./framework";
import { retirementGetParamsSchema, retirementIntentViewSchema, retirementPreviewParamsSchema, retirementPreviewSchema } from "../media/torrent-retirement-types";

export const torrentRetirementRouter = defineRouter({
  preview: defineMethod({ auth: "admin", readOnly: true,
    summary: "Preview narrow orphan-only retirement evidence, configuration and consumer blockers; never removes records.",
    paramsSchema: retirementPreviewParamsSchema, resultSchema: retirementPreviewSchema,
  }),
  get: defineMethod({ auth: "admin", readOnly: true, summary: "Read durable record-only retirement intent without raw daemon identity, paths or tracker data.",
    paramsSchema: retirementGetParamsSchema, resultSchema: retirementIntentViewSchema,
  }),
});
