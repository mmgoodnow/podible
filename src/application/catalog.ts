import type { z } from "zod";
import type { homeDiscoverySchema } from "../media/home-discovery";
import type { homeRecentSchema } from "../media/home-recent";
import type { AvailableMovie } from "../movies/types";
import type { tvRequestProgressSchema } from "../tv/request-progress";
import type { tvCatalogEntrySchema } from "../tv/types";
import { ApplicationError } from "./error";

type Entry = z.output<typeof tvCatalogEntrySchema>;
type TvCard = Pick<Entry, "key" | "title" | "year" | "tmdbId" | "posterUrl" | "backdropUrl"> &
  { entryId: number; availableEpisodes: number };

export function recentCatalog(d: { recent(limit: number): z.output<typeof homeRecentSchema> }, { limit }: { limit: number }) {
  return d.recent(limit);
}

export function discoverCatalog(d: { trending(): Promise<z.output<typeof homeDiscoverySchema>> }) {
  return d.trending();
}

type Artwork = {
  saved(): string | null;
  lookup(): Promise<{ tmdbId: number; backdropUrl: string | null } | null>;
};
export async function catalogBackdrop(d: Artwork, { tmdbId }: { kind: "movie" | "tv"; tmdbId: number }) {
  const saved = d.saved();
  if (saved) return { backdropUrl: saved };
  const result = await d.lookup();
  return { backdropUrl: result?.tmdbId === tmdbId ? result.backdropUrl : null };
}

export function availableCatalog(d: {
  movies(query: string, limit: number): AvailableMovie[];
  tv(query: string, limit: number): TvCard[];
}, { query, limit }: { query: string; limit: number }) {
  const movies = d.movies(query, limit + 1), tv = d.tv(query, limit + 1);
  return {
    movies: movies.slice(0, limit), tv: tv.slice(0, limit),
    movieTruncated: movies.length > limit, tvTruncated: tv.length > limit,
  };
}

type Seed = {
  title: string | null; provider: string | null; reusedBytes: number | null;
  episodeIds: number[]; registered: boolean; jobStatus?: string;
};
type Show = {
  entry: Entry;
  availableEpisodes: number;
  progress: z.output<typeof tvRequestProgressSchema>;
  requests: { id: number; selectedSeasons?: number[]; seasons: number[]; searchableAiredEpisodes: number }[];
  seeds: Seed[];
};

export async function catalogTvEntry(d: {
  visibleShow(entryId: number): Promise<Show | null>;
}, { entryId }: { entryId: number }) {
  const show = await d.visibleShow(entryId);
  if (!show) throw new ApplicationError(-32602, "TV show not found");
  return {
    entry: show.entry, availableEpisodes: show.availableEpisodes, progress: show.progress,
    requests: show.requests.map(r => ({
      id: r.id, seasons: r.selectedSeasons ?? r.seasons, searchable: r.searchableAiredEpisodes > 0,
    })),
    crossSeeds: show.seeds.flatMap(seed => {
      const status: "registered" | "preparing" | "queued" | null = seed.registered ? "registered"
        : seed.jobStatus === "running" ? "preparing" : seed.jobStatus === "queued" ? "queued" : null;
      return status ? [{ title: seed.title ?? "Cross-seed release", provider: seed.provider,
        status, reusedBytes: seed.reusedBytes, episodeIds: seed.episodeIds }] : [];
    }),
  };
}
