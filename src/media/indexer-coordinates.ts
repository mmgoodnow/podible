import type { Movie } from "../movies/types";
import type { TvEntry, TvEpisode } from "../tv/types";
import type { IndexerMedia, SearchOptions } from "./indexer-gateway";

type NumberingRow = [scheme: string, season: number | null, episode: number | null, absolute: number | null];
export type QueryEvidence = { media: IndexerMedia; query: string; title?: string; year?: number | null;
  aliases?: string[]; author?: string; numbering?: NumberingRow[] };

export function movieQueryEvidence(movie: Movie): QueryEvidence {
  return { media: "movie", query: movie.title + (movie.year ? " " + movie.year : ""), title: movie.title,
    aliases: movie.originalTitle !== movie.title ? [movie.originalTitle] : [], year: movie.year };
}

export function movieSearchIds(movie: Movie): SearchOptions["ids"] {
  return { ...(movie.imdbId ? { imdbid: movie.imdbId } : {}), tmdbid: String(movie.tmdbId) };
}

export function tvSearchEvidence(entry: Pick<TvEntry, "title"> & Partial<TvEntry>, episodes: TvEpisode[] = []): {
  evidence: QueryEvidence; options: SearchOptions;
} {
  const coordinates: NonNullable<SearchOptions["coordinates"]> = {};
  for (const [id, scheme] of [["tvdbid", "tvdb:aired"], ["tmdbid", "tmdb:aired"]] as const) {
    const mapped = episodes.map(ep => ep.numbering.filter(number => number.scheme === scheme && number.season !== null));
    const seasons = new Set(mapped.flat().map(number => number.season!));
    if (mapped.length && mapped.every(numbers => numbers.length > 0) && seasons.size === 1) {
      const single = mapped.length === 1 ? new Set(mapped[0]!.map(number => number.episode)) : null;
      const episode = single?.size === 1 ? single.values().next().value : undefined;
      coordinates[id] = { season: seasons.values().next().value!, ...(episode ? { episode } : {}) };
    }
  }
  const ids = { ...(entry.tvdbId ? { tvdbid: String(entry.tvdbId) } : {}), ...(entry.tmdbId ? { tmdbid: String(entry.tmdbId) } : {}) };
  const coordinate = coordinates.tvdbid ?? coordinates.tmdbid;
  const suffix = coordinate ? ` S${String(coordinate.season).padStart(2, "0")}${coordinate.episode ? `E${String(coordinate.episode).padStart(2, "0")}` : ""}` : "";
  const rows = episodes.flatMap(ep => ep.numbering.map((n): NumberingRow => [n.scheme.slice(0, 60), n.season, n.episode, n.absolute]));
  const numbering = [...new Map(rows.map(row => [JSON.stringify(row), row])).values()];
  return { evidence: { media: "tv", query: entry.title + suffix, title: entry.title, aliases: entry.aliases, year: entry.year, numbering },
    options: { ids, coordinates, requireCoordinates: episodes.length > 0 } };
}
