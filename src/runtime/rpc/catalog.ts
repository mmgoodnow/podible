import { defaultSettings } from "@podible/application/settings";
import * as operations from "../../application/catalog";
import type { JobStore } from "../../db/job-store";
import type { SettingsStore } from "../../db/settings-store";
import type { CrossSeedRepo } from "../../media/cross-seed-state";
import { homeDiscovery, homeDiscoverySchema } from "../../media/home-discovery";
import type { HomeRecentInput, readHomeRecent } from "../../media/home-recent";
import type { MovieRepo } from "../../movies/repo";
import { movieCatalog } from "../../movies/runtime";
import { catalogRouter } from "../../rpc/catalog-router";
import { configuredTvCatalog } from "../../tv/catalog";
import type { TvRepo } from "../../tv/repo";
import { prepareTvRequestProgress, tvRequestProgress } from "../../tv/request-progress";
import { nativeTvRequestScope, nativeTvRequestSeasonNumbers } from "../../tv/service";
import { tvCatalogEntrySchema } from "../../tv/types";
import { adminTorrentKey, readAdminTorrents, type AdminTransmissionReader } from "../admin-torrents";
import { bind, type RpcServices } from "./binding";

type Sources = Pick<SettingsStore, "readSettings"> & Pick<JobStore, "getJobStatuses"> & {
  readHomeRecent(input: HomeRecentInput): ReturnType<typeof readHomeRecent>;
  movies: Pick<MovieRepo, "movieByTmdb" | "availableCatalog">;
  tv: Pick<TvRepo, "availableCatalog" | "publishedEpisodeIds" | "showRequests" | "entry" | "showAcquisitions"
    | "showProgressEvents" | "showRequestedEpisodeIds" | "requestDownloadObservations" | "publishingEpisodeIds" | "requestHistory">;
  crossSeed: Pick<CrossSeedRepo, "showRegistrations">;
};

// Never pass raw torrent locators, offer URLs or client diagnostics to the operation.
const label = (value: string | null) => value?.replace(/(?:https?:\/\/|magnet:\?)[^\s]+/gi, "").trim().slice(0, 350) || null;

async function visibleShow(source: Sources, userId: number, entryId: number, transmission?: AdminTransmissionReader | null) {
  const { tv } = source;
  const available = new Set(tv.publishedEpisodeIds(entryId));
  const requests = tv.showRequests(entryId, userId);
  const entry = available.size || requests.length ? tv.entry(entryId) : null;
  if (!entry) return null;
  const acquisitions = tv.showAcquisitions(entry.id), events = tv.showProgressEvents(entry.id);
  const seeds = source.crossSeed.showRegistrations(entry.id);
  const jobStatuses = source.getJobStatuses([
    ...acquisitions.flatMap(a => a.job_id === null ? [] : [a.job_id]),
    ...seeds.flatMap(s => s.registered ? [] : [s.jobId]),
  ]);
  const requested = tv.showRequestedEpisodeIds(entry.id, userId);
  const requestByEpisode = new Map<number, number>();
  for (const [id, episodes] of requested) for (const episodeId of episodes) requestByEpisode.set(episodeId, id);
  const prepared = prepareTvRequestProgress({
    episodes: entry.episodes, available, events, acquisitions, jobStatuses, requestByEpisode,
    readTransfers: ids => tv.requestDownloadObservations(ids),
    readPublishingEpisodes: ids => tv.publishingEpisodeIds(ids),
  });
  const settings = prepared.bindings.length ? source.readSettings() : null;
  const sources = prepared.bindings.map(row => ({ media: "tv" as const, binding: { ...row, id: row.torrentId } }));
  const live = settings ? (await readAdminTorrents(sources, settings, Date.now(), transmission)).observations : undefined;
  const progress = prepared.project(live && new Map(sources.flatMap(item => {
    const sample = live.get(adminTorrentKey(item));
    return sample ? [[item.binding.id, sample] as const] : [];
  })));
  return {
    entry: tvCatalogEntrySchema.parse({ ...entry, episodes: [] }), availableEpisodes: available.size, progress,
    requests: requests.filter(r => r.withdrawn_at === null).map(r => {
      const scope = new Set(requested.get(r.id) ?? []);
      const episodes = entry.episodes.filter(ep => scope.has(ep.id));
      const own = tvRequestProgress({ episodes, available, events, acquisitions: tv.requestHistory(acquisitions, r), jobStatuses });
      return { id: r.id, selectedSeasons: nativeTvRequestSeasonNumbers(nativeTvRequestScope(r)),
        seasons: own.seasons.map(s => s.seasonNumber), searchableAiredEpisodes: own.searchableAiredEpisodes };
    }),
    seeds: seeds.map(s => ({
      title: label(s.title), provider: label(s.provider), reusedBytes: s.reusedBytes, episodeIds: s.episodeIds,
      registered: Boolean(s.registered), jobStatus: jobStatuses.get(s.jobId),
    })),
  };
}

export function bindings(source: Sources, { movieServices }: RpcServices, transmission?: AdminTransmissionReader | null) {
  const { routes } = catalogRouter;
  return [
    bind(routes.recent, operations.recentCatalog, ({ userId }) => ({
      recent: limit => source.readHomeRecent({ limit, userId }),
    })),
    bind(routes.discovery, operations.discoverCatalog, () => ({
      trending: async () => homeDiscoverySchema.parse(await homeDiscovery.get(source.readSettings()?.movies.tmdbAccessToken)),
    })),
    bind(routes.backdrop, operations.catalogBackdrop, (_, { kind, tmdbId }) => kind === "movie" ? {
      saved: () => source.movies.movieByTmdb(tmdbId)?.backdropUrl ?? null,
      lookup: async () => {
        const settings = source.readSettings() ?? defaultSettings();
        const { tmdbAccessToken, seerr } = settings.movies;
        if (!movieServices && !tmdbAccessToken && !(seerr.url && seerr.apiKey)) return null;
        const movie = await (movieServices?.catalog ?? movieCatalog(settings)).get(tmdbId);
        return { tmdbId: movie.tmdbId, backdropUrl: movie.backdropUrl ?? null };
      },
    } : {
      saved: () => null,
      lookup: async () => {
        const settings = source.readSettings();
        if (!settings?.movies.tmdbAccessToken) return null;
        return { tmdbId, backdropUrl: await configuredTvCatalog(settings).backdrop?.(tmdbId) ?? null };
      },
    }),
    bind(routes.available, operations.availableCatalog, () => ({
      movies: (query, limit) => source.movies.availableCatalog(query, limit),
      tv: (query, limit) => source.tv.availableCatalog(query, limit),
    })),
    bind(routes.tvEntry, operations.catalogTvEntry, ({ userId }) => ({
      visibleShow: entryId => visibleShow(source, userId, entryId, transmission),
    })),
  ];
}
