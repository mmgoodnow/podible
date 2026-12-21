import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { stewardshipStatusParamsSchema, stewardshipStatusSchema, stewardshipCollectParamsSchema,
  stewardshipCollectResultSchema } from "../media/torrent-stewardship-types";

export const stewardshipRouter = defineRouter({
  status: defineMethod(adminQuery,
    "Read one bounded combined page of private-torrent observations and title links; never collects or writes on page load.",
    stewardshipStatusParamsSchema, stewardshipStatusSchema),
  collect: defineMethod(adminMutation,
    "Read the next bounded private Transmission batch and persist sanitized observations; never sends control commands.",
    stewardshipCollectParamsSchema, stewardshipCollectResultSchema),
});
