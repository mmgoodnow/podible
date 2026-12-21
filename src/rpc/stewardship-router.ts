import { defineMethod, defineRouter } from "./framework";
import { stewardshipStatusParamsSchema, stewardshipStatusSchema, stewardshipCollectParamsSchema,
  stewardshipCollectResultSchema } from "../media/torrent-stewardship-types";

export const stewardshipRouter = defineRouter({
  status: defineMethod({ auth: "admin", readOnly: true,
    summary: "Read one bounded combined page of private-torrent observations and title links; never collects or writes on page load.",
    paramsSchema: stewardshipStatusParamsSchema, resultSchema: stewardshipStatusSchema,
  }),
  collect: defineMethod({ auth: "admin",
    summary: "Read the next bounded private Transmission batch and persist sanitized observations; never sends control commands.",
    paramsSchema: stewardshipCollectParamsSchema, resultSchema: stewardshipCollectResultSchema,
  }),
});
