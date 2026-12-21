import { z } from "zod";
import { defineMethod, defineRouter, userQuery } from "./framework";
import { availableMovieSchema } from "../movies/types";
import { tvCatalogEntrySchema } from "../tv/types";
import { homeRecentSchema } from "../media/home-recent";
import { homeDiscoverySchema } from "../media/home-discovery";
import { backdropUrlSchema } from "../media/tmdb-artwork";
import { tvRequestProgressSchema } from "../tv/request-progress";

const id = z.number().int().positive();
export const catalogRouter = defineRouter({
  recent: defineMethod(userQuery,
    "Bounded shared library rails ordered by verified publication and actual episode air dates.",
    z.object({ limit: z.number().int().min(1).max(20).default(12) }).strict(), homeRecentSchema),
  discovery: defineMethod(userQuery,
    "Server-cached public trending lists using the existing TMDB configuration, without per-card lookups.",
    z.object({}).strict(), homeDiscoverySchema),
  backdrop: defineMethod(userQuery, "Read landscape artwork for the focused title without enriching the whole library.",
    z.object({ kind: z.enum(["movie", "tv"]), tmdbId: id.safe() }).strict(),
    z.object({ backdropUrl: backdropUrlSchema })
  ),
  available: defineMethod(userQuery,
    "Search already-published shared movies/TV without waiting on remote catalogs or exposing anyone's requests.",
    z.object({ query: z.string().trim().max(200).default(""), limit: z.number().int().min(1).max(100).default(50) }).strict(),
    z.object({
      movies: z.array(availableMovieSchema),
      tv: z.array(tvCatalogEntrySchema.pick({
        key: true, title: true, year: true, tmdbId: true, posterUrl: true, backdropUrl: true,
      }).extend({ entryId: id, availableEpisodes: z.number().int().nonnegative() })),
      movieTruncated: z.boolean(), tvTruncated: z.boolean(),
    })
  ),
  tvEntry: defineMethod(userQuery,
    "Read one TV show with episode availability, acquisition progress and the viewer's request actions.",
    z.object({ entryId: id }).strict(),
    z.object({ entry: tvCatalogEntrySchema, availableEpisodes: z.number().int().nonnegative(),
      progress: tvRequestProgressSchema,
      requests: z.array(z.object({ id, seasons: z.array(z.number()), searchable: z.boolean() })),
      crossSeeds: z.array(z.object({ title: z.string(), provider: z.string().nullable(),
        status: z.enum(["queued", "preparing", "registered"]), reusedBytes: z.number().nonnegative().nullable(),
        episodeIds: z.array(id) })),
    })
  ),
});
