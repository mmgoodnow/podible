import { z } from "zod";
import { defineMethod, defineRouter, userMutation, userQuery } from "./framework";

const title = z.object({ kind: z.enum(["movie", "tv"]), tmdbId: z.number().int().positive().safe() }).strict();
const watch = z.object({ status: z.enum(["unavailable", "eligible", "watching"]) });

export const notificationsRouter = defineRouter({
  watchStatus: defineMethod(userQuery, "Check whether to watch this title without adding a media request.",
    title, watch),
  setWatch: defineMethod(userMutation, "Opt in or out of availability email for already-requested media.",
    title.extend({ enabled: z.boolean() }), watch),
});
