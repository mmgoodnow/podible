import { methods } from "@podible/application/capabilities";
import type { LibraryStore } from "../../db/library-store";
import { readTvClaims } from "../../db/lifecycle/publication-reads";
import type { Database } from "bun:sqlite";
import { settings } from "../persistence/accounts";
import { readHomeRecent } from "../persistence/queries";
import { crossSeed } from "../persistence/transfers";
import { movies, tv, videoProgress } from "../persistence/video";
import { defaultSettings } from "@podible/application/settings";
import * as operations from "../../application/catalog";
import { homeDiscovery, homeDiscoverySchema } from "../../media/home-discovery";
import { movieCatalog } from "../../movies/runtime";
import { catalogRouter } from "../../rpc/catalog-router";
import { configuredTvCatalog } from "../../tv/catalog";
import { prepareTvRequestProgress, tvRequestProgress } from "../../tv/request-progress";
import { nativeTvRequestScope, nativeTvRequestSeasonNumbers } from "../../tv/service";
import { tvCatalogEntrySchema } from "../../tv/types";
import { adminTorrentKey, readAdminTorrents, type AdminTransmissionReader } from "../admin-torrents";
import { bind, type RpcServices } from "./binding";
import { viewerIdentity } from "./viewer";
import type { FamilyIdentity } from "@podible/application/formats";

// Never pass raw torrent locators, offer URLs or client diagnostics to the operation.
const label = (value: string | null) => value?.replace(/(?:https?:\/\/|magnet:\?)[^\s]+/gi, "").trim().slice(0, 350) || null;

function showProgress(db: Database, jobs: LibraryStore, binding: FamilyIdentity<"tv">) {
  const config = settings(db);
  const shows = tv(db);
  return {
    readSettings: config.readSettings.bind(config),
    getJobStatuses: jobs.getJobStatuses.bind(jobs),
    progress: (ids:number[]) => videoProgress(db,"tv",ids),
    crossSeed: methods(crossSeed(db), "showRegistrations"),
    tv: {
      publishedEpisodeIds: (entryId: number) => shows.publishedEpisodeIds(entryId, binding),
      ...methods(shows, "showRequests", "entry", "showAcquisitions", "showProgressEvents"),
      claims: (entryId: number, userId: number) => readTvClaims(db, { entryId, userId }, binding),
      ...methods(shows, "requestDownloadObservations", "publishingEpisodeIds"),
    },
  };
}

async function visibleShow(source: ReturnType<typeof showProgress>, userId: number, entryId: number, transmission?: AdminTransmissionReader | null) {
  const { tv } = source;
  const available = new Set(tv.publishedEpisodeIds(entryId));
  const requests = tv.showRequests(entryId, userId);
  const entry = available.size || requests.length ? tv.entry(entryId) : null;
  if (!entry) return null;
  const requested = tv.claims(entry.id, userId);
  const byEpisode = new Map([...requested.values()].flat().map(item => [item.episode_id, item] as const));
  const items = [...byEpisode.values()];
  const relevant = new Set(items.map(item => item.attempt_id));
  const acquisitions = tv.showAcquisitions(entry.id).filter(a => relevant.has(a.id));
  const events = tv.showProgressEvents(entry.id);
  const seeds = source.crossSeed.showRegistrations(entry.id);
  const seedStatuses = source.getJobStatuses(seeds.flatMap(s => s.registered || s.jobId===null ? [] : [s.jobId]));
  const operations = source.progress(acquisitions.map(a => a.id));
  const jobStatuses = new Map([...operations].map(([id,row]) => [id,row.status]));
  const requestByEpisode = new Map(items.map(item => [item.episode_id, item.request_id]));
  const prepared = prepareTvRequestProgress({
    episodes: entry.episodes, items, available, events, acquisitions, jobStatuses, requestByEpisode,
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
      const items = requested.get(r.id) ?? [];
      const scope = new Set(items.map(i => i.episode_id));
      const episodes = entry.episodes.filter(ep => scope.has(ep.id));
      const own = tvRequestProgress({ episodes, items, available, events, acquisitions, jobStatuses });
      return { id: r.id, selectedSeasons: nativeTvRequestSeasonNumbers(nativeTvRequestScope(r)),
        seasons: own.seasons.map(s => s.seasonNumber), searchableAiredEpisodes: own.searchableAiredEpisodes };
    }),
    seeds: seeds.map(s => ({
      title: label(s.title), provider: label(s.provider), reusedBytes: s.reusedBytes, episodeIds: s.episodeIds,
      registered: Boolean(s.registered), jobStatus: s.jobId===null ? s.operationStatus ?? undefined : seedStatuses.get(s.jobId),
    })),
  };
}

export function bindings(db: Database, jobs: LibraryStore, movieServices?: RpcServices["movieServices"], transmission?: AdminTransmissionReader | null,
  itemServices?: RpcServices["itemServices"]) {
  const film = movies(db);
  const shows = tv(db);
  const config = settings(db);
  const recent = readHomeRecent(db);
  const { routes } = catalogRouter;
  return [
    bind(routes.recent, operations.recentCatalog, ({ userId }) => ({
      recent: limit => recent({ limit, userId }, {
        book: viewerIdentity(itemServices, "book"),
        movie: viewerIdentity(itemServices, "movie"),
        tv: viewerIdentity(itemServices, "tv"),
      }),
    })),
    bind(routes.discovery, operations.discoverCatalog, () => ({
      trending: async () => homeDiscoverySchema.parse(await homeDiscovery.get(config.readSettings()?.movies.tmdbAccessToken)),
    })),
    bind(routes.backdrop, operations.catalogBackdrop, (_, { kind, tmdbId }) => kind === "movie" ? {
      saved: () => film.movieByTmdb(tmdbId)?.backdropUrl ?? null,
      lookup: async () => {
        const settings = config.readSettings() ?? defaultSettings();
        const { tmdbAccessToken, seerr } = settings.movies;
        if (!movieServices && !tmdbAccessToken && !(seerr.url && seerr.apiKey)) return null;
        const movie = await (movieServices?.catalog ?? movieCatalog(settings)).get(tmdbId);
        return { tmdbId: movie.tmdbId, backdropUrl: movie.backdropUrl ?? null };
      },
    } : {
      saved: () => null,
      lookup: async () => {
        const settings = config.readSettings();
        if (!settings?.movies.tmdbAccessToken) return null;
        return { tmdbId, backdropUrl: await configuredTvCatalog(settings).backdrop?.(tmdbId) ?? null };
      },
    }),
    bind(routes.available, operations.availableCatalog, () => ({
      movies: (query, limit) => film.availableCatalog(query, limit, viewerIdentity(itemServices, "movie")),
      tv: (query, limit) => shows.availableCatalog(query, limit, viewerIdentity(itemServices, "tv")),
    })),
    bind(routes.tvEntry, operations.catalogTvEntry, ({ userId }) => ({
      visibleShow: entryId => visibleShow(showProgress(db, jobs, viewerIdentity(itemServices, "tv")), userId, entryId, transmission),
    })),
  ];
}
