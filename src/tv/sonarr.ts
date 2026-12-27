import { z } from "zod";
import { tvPosterFromImages, tvPosterUrl, type TvCatalogEntry } from "./types";
import {
  approvedSeerrTv,
  sonarrInstance,
  TvUpstreamError,
  TvUpstreamHttp,
  tvWire,
  type SeerrTvRequest,
  type TvFetcher,
} from "./upstream";

export interface SonarrSettings {
  url: string;
  apiKey: string;
}
export interface SonarrSeriesRef {
  tvdbId?: number | null;
  tmdbId?: number | null;
  sonarrSeriesId?: number | null;
}
const localId = z.number().int().positive();
const providerId = z.number().int().nonnegative().nullable().optional();
const coordinate = z.number().int().nonnegative();
const seriesSchema = z.object({
  id: localId,
  tvdbId: providerId,
  tmdbId: providerId,
  title: z.string().min(1),
  alternateTitles: z.array(z.object({ title: z.string() })).max(1000).nullable().optional(),
  year: z.number().int().nonnegative().nullable().optional(),
  seriesType: z.enum(["standard", "daily", "anime"]),
  images: z.unknown().optional(),
  remotePoster: z.unknown().optional(),
});
const episodeSchema = z.object({
  id: localId,
  seriesId: localId,
  tvdbId: providerId,
  title: z.string(),
  seasonNumber: coordinate,
  episodeNumber: coordinate,
  airDate: z.iso.date().nullable().optional(),
  airDateUtc: z.string().datetime({ offset: true }).nullable().optional(),
  runtime: z.number().int().nonnegative().nullable().optional(),
  absoluteEpisodeNumber: coordinate.nullable().optional(),
  sceneSeasonNumber: coordinate.nullable().optional(),
  sceneEpisodeNumber: coordinate.nullable().optional(),
  sceneAbsoluteEpisodeNumber: coordinate.nullable().optional(),
  unverifiedSceneNumbering: z.boolean().optional(),
});
type SeriesWire = z.infer<typeof seriesSchema>;
type EpisodeWire = z.infer<typeof episodeSchema>;
const known = (id: number | null | undefined): id is number => !!id && id > 0;

function seriesKey(series: SeriesWire, instance: string): string {
  return known(series.tvdbId) ? `tvdb:${series.tvdbId}`
    : known(series.tmdbId) ? `tmdb:${series.tmdbId}`
    : `sonarr:${instance}:${series.id}`;
}
function episodeKey(episode: EpisodeWire, instance: string): string {
  return known(episode.tvdbId) ? `tvdb:${episode.tvdbId}`
    : `sonarr:${instance}:${episode.id}`;
}

export class MissingSonarrSeries extends TvUpstreamError {
  constructor() { super("sonarr", "series not found by external identity"); }
}

/** Sonarr v3 catalog reads; no search/add/monitor/command endpoint capability. */
export class SonarrCatalog {
  readonly instance: string;
  #http: TvUpstreamHttp;
  constructor(settings: SonarrSettings, fetcher: TvFetcher = fetch) {
    this.#http = new TvUpstreamHttp("sonarr", {
      url: settings.url, apiKey: settings.apiKey,
    }, fetcher);
    this.instance = sonarrInstance(settings.url);
  }

  async #series(id: number): Promise<SeriesWire> {
    tvWire("sonarr", localId, id);
    const series = tvWire("sonarr", seriesSchema, await this.#http.get(`series/${id}`));
    if (series.id !== id) throw new TvUpstreamError("sonarr", "different series identity");
    return series;
  }

  #entry(series: SeriesWire, episodes: EpisodeWire[]): TvCatalogEntry {
    const instance = this.instance;
    const source = `sonarr:${instance}`;
    const episodeKeys = new Set<string>();
    const localIds = new Set<number>();
    return {
      key: seriesKey(series, instance),
      tvdbId: series.tvdbId || null,
      tmdbId: series.tmdbId || null,
      title: this.#http.clean(series.title),
      aliases: [...new Set((series.alternateTitles ?? []).map((a) => this.#http.clean(a.title)).filter(Boolean))],
      year: series.year || null,
      posterUrl: tvPosterFromImages(series.images) ?? tvPosterUrl(series.remotePoster),
      anime: series.seriesType === "anime",
      source,
      refs: [
        { provider: "sonarr", id: String(series.id), instance, source: `${source}:api/v3/series` },
        ...(known(series.tvdbId) ? [{ provider: "tvdb" as const, id: String(series.tvdbId), instance: null, source }] : []),
        ...(known(series.tmdbId) ? [{ provider: "tmdb" as const, id: String(series.tmdbId), instance: null, source }] : []),
      ],
      episodes: episodes.map((episode) => {
        const key = episodeKey(episode, instance);
        if (episode.seriesId !== series.id || episodeKeys.has(key) || localIds.has(episode.id))
          throw new TvUpstreamError("sonarr", "conflicting episode identity");
        episodeKeys.add(key);
        localIds.add(episode.id);
        const mappingSource = `${source}:api/v3/episode`;
        const numbering: TvCatalogEntry["episodes"][number]["numbering"] = [];
        const add = (scheme: string, season: number | null, number: number | null, absolute: number | null) =>
          numbering.push({ scheme, season, episode: number, absolute, source: mappingSource });
        add(`${source}:aired`, episode.seasonNumber, episode.episodeNumber, null);
        if (known(episode.tvdbId)) add("tvdb:aired", episode.seasonNumber, episode.episodeNumber, null);
        if (known(episode.absoluteEpisodeNumber)) {
          add(`${source}:absolute`, null, null, episode.absoluteEpisodeNumber);
          if (known(episode.tvdbId)) add("tvdb:absolute", null, null, episode.absoluteEpisodeNumber);
        }
        // Unverified scene mappings must not become acquisition identities.
        if (!episode.unverifiedSceneNumbering) {
          if (episode.sceneSeasonNumber != null && known(episode.sceneEpisodeNumber))
            add(`${source}:scene`, episode.sceneSeasonNumber, episode.sceneEpisodeNumber, null);
          if (known(episode.sceneAbsoluteEpisodeNumber))
            add(`${source}:scene-absolute`, null, null, episode.sceneAbsoluteEpisodeNumber);
        }
        return {
          key,
          title: this.#http.clean(episode.title),
          airDate: episode.airDateUtc ?? episode.airDate ?? null,
          runtimeMinutes: episode.runtime || null,
          numbering,
          refs: [
            { provider: "sonarr" as const, id: String(episode.id), instance, source: mappingSource },
            ...(known(episode.tvdbId) ? [{ provider: "tvdb" as const, id: String(episode.tvdbId), instance: null, source: mappingSource }] : []),
          ],
          identity: { stability: known(episode.tvdbId) ? "provider" as const : "ephemeral" as const, source: mappingSource },
        };
      }),
      // Sonarr's title/alternate-title strings do not establish anime relations.
      relations: [],
    };
  }

  async #catalog(series: SeriesWire): Promise<TvCatalogEntry> {
    const episodes = tvWire("sonarr", z.array(episodeSchema).max(50_000),
      await this.#http.get(`episode?seriesId=${series.id}`));
    return this.#entry(series, episodes);
  }

  async #resolveSeries(ref: SonarrSeriesRef): Promise<SeriesWire> {
    const parsed = tvWire("sonarr", z.object({
      tvdbId: localId.nullable().optional(),
      tmdbId: localId.nullable().optional(),
      sonarrSeriesId: localId.nullable().optional(),
    }).refine((r) => r.tvdbId || r.tmdbId), ref);
    const matches = (series: SeriesWire) =>
      (known(parsed.tvdbId) ? series.tvdbId === parsed.tvdbId : series.tmdbId === parsed.tmdbId) &&
      !(known(parsed.tvdbId) && known(series.tvdbId) && parsed.tvdbId !== series.tvdbId) &&
      !(known(parsed.tmdbId) && known(series.tmdbId) && parsed.tmdbId !== series.tmdbId);
    if (parsed.sonarrSeriesId) {
      const series = await this.#series(parsed.sonarrSeriesId);
      if (!matches(series)) throw new TvUpstreamError("sonarr", "local series ID failed the external identity cross-check");
      return series;
    }
    const series = tvWire("sonarr", z.array(seriesSchema).max(10_000),
      await this.#http.get(known(parsed.tvdbId) ? `series?tvdbId=${parsed.tvdbId}` : "series"));
    const candidates = series.filter(matches);
    if (!candidates.length) {
      if (series.some(item => (known(parsed.tvdbId) && item.tvdbId === parsed.tvdbId) ||
          (known(parsed.tmdbId) && item.tmdbId === parsed.tmdbId)))
        throw new TvUpstreamError("sonarr", "conflicting external series identity");
      throw new MissingSonarrSeries();
    }
    if (candidates.length !== 1) throw new TvUpstreamError("sonarr", "ambiguous external series identity");
    return candidates[0]!;
  }

  async resolve(ref: SonarrSeriesRef): Promise<TvCatalogEntry> { return this.#catalog(await this.#resolveSeries(ref)); }

  /** Artwork-only intake: exact work cross-check, no episode/release search or external mutation. */
  async poster(ref: SonarrSeriesRef): Promise<string | null> {
    const series = await this.#resolveSeries(ref);
    return tvPosterFromImages(series.images) ?? tvPosterUrl(series.remotePoster);
  }

  async get(key: string): Promise<TvCatalogEntry> {
    const external = /^(tvdb|tmdb):([1-9]\d*)$/.exec(key);
    if (external) return this.resolve({ [external[1]! + "Id"]: Number(external[2]) });
    const local = /^sonarr:([a-f0-9]{20}):([1-9]\d*)$/.exec(key);
    if (!local || local[1] !== this.instance)
      throw new TvUpstreamError("sonarr", "invalid or foreign-instance series key");
    return this.#catalog(await this.#series(Number(local[2])));
  }

  async resolveSeerr(request: SeerrTvRequest): Promise<TvCatalogEntry> {
    if (!approvedSeerrTv(request)) throw new TvUpstreamError("seerr", "request has no explicitly approved seasons");
    const entry = await this.resolve({
      tvdbId: request.media.tvdbId,
      tmdbId: request.media.tmdbId,
      // Seerr keeps separate Sonarr associations for standard and 4K requests.
      sonarrSeriesId: request.is4k ? request.media.externalServiceId4k : request.media.externalServiceId,
    });
    // The approved request supplies an explicit work-level bridge even when Sonarr omits TMDB.
    if (entry.tmdbId === null && request.media.tvdbId === entry.tvdbId)
      return { ...entry, tmdbId: request.media.tmdbId, refs: [...(entry.refs ?? []), {
        provider: "tmdb", id: String(request.media.tmdbId), instance: null, source: `seerr:request:${request.id}:tvdb-work-link`,
      }] };
    return entry;
  }
}
