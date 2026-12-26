import { z } from "zod";
import { maxEpisodes } from "@podible/tv/episodes";

// Persisted season selections can outlive their original publisher.
// Retirement still verifies the exact roster that owns these files.
const id = z.number().int().positive().safe();
export const tvSeasonPromotionSchema = z.object({
  season: id, revision: z.number().int().nonnegative(), fingerprint: z.string().regex(/^[0-9a-f]{64}$/),
  episodeIds: z.array(id).min(2).max(maxEpisodes),
}).strict();
