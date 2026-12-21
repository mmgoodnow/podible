import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { availableMovieSchema } from "../movies/types";
import { tvCatalogEntrySchema } from "../tv/types";
import { homeRecentSchema } from "../media/home-recent";
import { homeDiscoverySchema } from "../media/home-discovery";
import { backdropUrlSchema } from "../media/tmdb-artwork";
import { tvRequestProgressSchema } from "../tv/request-progress";

const id = z.number().int().positive();
export const catalogRouter = defineRouter({
  recent: defineMethod({ auth: "user", readOnly: true,
    summary: "Bounded shared library rails ordered by verified publication and actual episode air dates.",
    paramsSchema: z.object({ limit: z.number().int().min(1).max(20).default(12) }).strict(),
    resultSchema: homeRecentSchema,
  }),
  discovery: defineMethod({ auth: "user", readOnly: true,
    summary: "Server-cached public trending lists using the existing TMDB configuration, without per-card lookups.",
    paramsSchema: z.object({}).strict(), resultSchema: homeDiscoverySchema,
  }),
  backdrop: defineMethod({ auth: "user", readOnly: true,
    summary: "Read landscape artwork for the focused title without enriching the whole library.",
    paramsSchema: z.object({ kind: z.enum(["movie", "tv"]), tmdbId: id.safe() }).strict(),
    resultSchema: z.object({ backdropUrl: backdropUrlSchema }),
  }),
  available: defineMethod({ auth: "user", readOnly: true,
    summary: "Search already-published shared movies/TV without waiting on remote catalogs or exposing anyone's requests.",
    paramsSchema: z.object({ query: z.string().trim().max(200).default(""), limit: z.number().int().min(1).max(100).default(50) }).strict(),
    resultSchema: z.object({ movies: z.array(availableMovieSchema), tv: z.array(tvCatalogEntrySchema.pick({ key: true, title: true,
      year: true, tmdbId: true, posterUrl: true, backdropUrl: true }).extend({ entryId: id, availableEpisodes: z.number().int().nonnegative() })),
      movieTruncated: z.boolean(), tvTruncated: z.boolean() }),
  }),
  tvEntry: defineMethod({ auth: "user", readOnly: true,
    summary: "Read one TV show with episode availability, acquisition progress and the viewer's request actions.",
    paramsSchema: z.object({ entryId: id }).strict(),
    resultSchema: z.object({ entry: tvCatalogEntrySchema, availableEpisodes: z.number().int().nonnegative(),
      progress: tvRequestProgressSchema,
      requests: z.array(z.object({ id, seasons: z.array(z.number()), searchable: z.boolean() })),
      crossSeeds: z.array(z.object({ title: z.string(), provider: z.string().nullable(),
        status: z.enum(["queued", "preparing", "registered"]), reusedBytes: z.number().nonnegative().nullable(),
        episodeIds: z.array(id) })),
    }),
  }),
});
