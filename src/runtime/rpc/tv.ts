import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { z } from "zod";
import * as operations from "../../application/tv";
import type { JobStore } from "../../db/job-store";
import type { SettingsStore } from "../../db/settings-store";
import { failureMessage } from "../../job-outcome";
import { ensurePresentIntent } from "../../media/retention-service";
import { seerrInstance } from "../../media/seerr";
import { tvRouter } from "../../rpc/tv-router";
import { configuredTvCatalog, TvCatalogError, tvSearchResultSchema, tvSeriesDetailsSchema,
  tvSpecialSchema, type TvCatalog } from "../../tv/catalog";
import { tvRequestProgress } from "../../tv/request-progress";
import type { TvRepo } from "../../tv/repo";
import { nativeTvRequestScope, nativeTvRequestSeasonNumbers, requestTvSelection, withdrawTvRequest } from "../../tv/service";
import { tvSeerrFeedKey } from "../../tv/sync";
import { tvCatalogEntrySchema, type TvRequest } from "../../tv/types";
import { bind, bindPrivate, type RpcServices } from "./binding";

type Sources = Parameters<typeof requestTvSelection>[0] & Parameters<typeof withdrawTvRequest>[0]
  & Pick<JobStore, "getJobs" | "getJobStatuses" | "latestJobByType">
  & Pick<SettingsStore, "getJsonState" | "readSettings">
  & {
    tv: Pick<TvRepo, "acquisitions" | "activeEpisodes" | "entry" | "events" | "origins" | "publishedEpisodeKeys"
      | "publishingEpisodeIds" | "requestById" | "requestCards" | "requestDownloadObservations"
      | "requestHistory" | "requestedEpisodeIds" | "requestedEpisodeKeys" | "requests"
      | "target" | "visibleShowId" | "wantedEpisodeIds">;
  };

async function catalogResult<T>(read: () => Promise<T>) {
  try { return { value: await read() } as const; }
  catch (error) {
    if (!(error instanceof TvCatalogError)) throw error;
    return { failure: { message: error.message, reason: error.kind } } as const;
  }
}

function syncConfigured({ movies, tv }: AppSettings) {
  return Boolean(movies.seerr.url && movies.seerr.apiKey && tv.sonarrUrl && tv.sonarrApiKey &&
    tv.managedRoot && tv.plexSectionId && tv.plexViewPath);
}

// Progress reads can touch private job diagnostics and torrent bindings. Only the
// scoped projection crosses the boundary; raw decisions stay in the admin presenter.
function requestFacts(source: Sources, request: TvRequest, detail: boolean, decisions?: Map<number, unknown>): operations.RequestFacts {
  const { tv } = source;
  const requestId = request.id;
  const target = tv.target(request.target_id)!;
  const entry = tv.entry(target.entry_id)!;
  const requested = new Set(tv.wantedEpisodeIds(requestId));
  const episodes = entry.episodes.filter(episode => requested.has(episode.id));
  const available = new Set(tv.activeEpisodes(target.id).map(episode => episode.episode_id));
  const all = tv.acquisitions(target.id);
  const own = tv.requestHistory(all, request);
  const acquisitions = decisions ? all : own;
  const jobs = source.getJobs(acquisitions.flatMap(a => a.job_id ? [a.job_id] : []));
  const jobStatuses = new Map([...jobs].map(([id, job]) => [id, job.status] as const));
  const ids = new Set(acquisitions.map(a => a.id));
  const events = tv.events(target.id);
  const scope = nativeTvRequestScope(request);
  return {
    requestId, targetId: target.id, entryId: entry.id, entry: tvCatalogEntrySchema.parse(entry),
    externalRequestId: decisions ? tv.origins().find(origin => origin.requestId === requestId)?.externalRequestId : undefined,
    withdrawn: request.withdrawn_at !== null, hasDemand: requested.size > 0,
    evicted: requested.size > 0 && source.retention.get({ namespace: "tv-target", id: String(target.id) })?.desiredPresence === "evicted",
    seasonNumbers: nativeTvRequestSeasonNumbers(scope), specialEpisodeKeys: scope?.specialEpisodeKeys,
    episodes: episodes.map(ep => ({
      available: available.has(ep.id), airDate: ep.airDate,
      seasons: ep.numbering.flatMap(n => n.scheme === "tvdb:aired" && n.season !== null ? [n.season] : []),
    })),
    progress: tvRequestProgress({
      episodes, available, events, jobStatuses, acquisitions: own,
      readTransfers: detail ? ids => tv.requestDownloadObservations(ids) : undefined,
      readPublishingEpisodes: detail ? ids => tv.publishingEpisodeIds(ids) : undefined,
    }),
    acquisitions: acquisitions.map(a => {
      const job = a.job_id ? jobs.get(a.job_id) : null;
      if (decisions && a.decision_json) decisions.set(a.id, JSON.parse(a.decision_json));
      return {
        id: a.id, jobId: a.job_id, status: job?.status ?? "unknown", reason: a.reason,
        error: job && (decisions || a.request_id === requestId) ? failureMessage(job) : null,
      };
    }),
    events: events.filter(event => decisions || (event.acquisitionId !== null && ids.has(event.acquisitionId)))
      .map(({ stage, createdAt, message }) => ({ stage, createdAt, message: decisions ? message : undefined })),
  };
}

function adminEvidence(source: Sources) {
  const decisions = new Map<number, unknown>();
  return {
    read: (request: TvRequest) => requestFacts(source, request, false, decisions),
    present: (view: operations.RequestView) => ({
      ...view, acquisitions: view.acquisitions.map(a => ({ ...a, decision: decisions.get(a.id) ?? null })),
    }),
  };
}

function recovery(source: Sources, request: TvRequest, episodeId?: number) {
  const { id: requestId, target_id: targetId } = request;
  const episodes = episodeId === undefined ? undefined : [episodeId];
  return {
    withdrawn: Boolean(request.withdrawn_at),
    restoreDemand: () => { source.tvRetention.restoreDemand(targetId, episodes ?? source.tv.requestedEpisodeIds(requestId)); },
    ensurePresent: (reason: string) => { ensurePresentIntent(source, { namespace: "tv-target", id: String(targetId) }, reason); },
    admitRecovery: () => source.admit({ kind: "tv", requestId, reason: "recovery", seasons: true, episodes })
      .primary?.acquisition.jobId ?? null,
  };
}

export function bindings(source: Sources, _services: RpcServices, options: { catalog?: TvCatalog } = {}) {
  const { routes } = tvRouter;
  const { tv } = source;
  const settings = () => source.readSettings() ?? defaultSettings();
  const catalog = () => options.catalog ?? configuredTvCatalog(settings());
  const configured = () => Boolean(options.catalog || settings().movies.tmdbAccessToken.trim());
  const sync = (payload: { backfillRequestIds?: number[] }) => ({
    configured: () => syncConfigured(source.getSettings()),
    enqueue: (idempotencyKey: string) => source.createJob({ type: "tv_sync", payload, idempotencyKey, maxAttempts: 3 }).id,
  });
  function mine<T>(userId: number, project: (request: TvRequest) => T) {
    return (id: number) => {
      const request = tv.requestById(id);
      return request?.user_id === userId ? project(request) : null;
    };
  }

  return [
    bind(routes.search, operations.searchTv, () => ({
      configured, search: query => catalogResult(async () => tvSearchResultSchema.array().parse(await catalog().search(query))),
    })),
    bind(routes.details, operations.tvDetails, ({ userId }) => ({
      configured,
      visibleShowId: id => tv.visibleShowId(id, userId),
      details: id => catalogResult(async () => {
        const details = await catalog().details(id);
        return {
          ...tvSeriesDetailsSchema.parse(details),
          specials: tvSpecialSchema.array().optional().parse(details.specials),
          episodeKeysBySeason: new Map(Array.from(details.episodeKeysBySeason ?? [], ([n, keys]) => [n, [...keys]])),
        };
      }),
      published: keys => tv.publishedEpisodeKeys(keys),
      requested: keys => tv.requestedEpisodeKeys(keys),
    })),
    bind(routes.request, operations.requestTv, ({ userId }) => ({
      requestSelection: input => catalogResult(async () => {
        const { requestId } = await requestTvSelection(source, catalog(), userId, input);
        return requestFacts(source, tv.requestById(requestId)!, false);
      }),
    })),
    bind(routes.myRequests, operations.myTvRequests, ({ userId }) => ({
      mine: () => tv.requests(userId).map(request => requestFacts(source, request, false)),
    })),
    bind(routes.requestCards, operations.myTvRequestCards, ({ userId }) => ({
      cards: () => {
        const cards = tv.requestCards(userId);
        const jobs = source.getJobStatuses(cards.flatMap(c => c.latestJobId === null ? [] : [c.latestJobId]));
        return cards.map(({ latestJobId, evicted, seasons, ...card }) => ({
          ...card, evicted: Boolean(evicted), seasons: z.array(z.number().nullable()).parse(JSON.parse(seasons)),
          latestStatus: latestJobId === null ? null : jobs.get(latestJobId) ?? "unknown",
        }));
      },
    })),
    bind(routes.myRequest, operations.myTvRequest, ({ userId }) => ({
      mine: mine(userId, request => requestFacts(source, request, true)),
    })),
    bind(routes.withdraw, operations.withdrawTv, ({ userId }) => ({
      mine: mine(userId, ({ id }) => ({
        withdraw: () => { withdrawTvRequest(source, id); },
        read: () => requestFacts(source, tv.requestById(id)!, false),
      })),
    })),
    bind(routes.retryMyRequest, operations.retryMyTvRequest, ({ userId }, { episodeId }) => ({
      transaction: run => source.transaction(run),
      mine: mine(userId, request => ({
        ...recovery(source, request, episodeId),
        read: () => requestFacts(source, tv.requestById(request.id)!, true),
      })),
    })),
    bind(routes.status, operations.tvStatus, () => ({
      feed: () => {
        const s = settings(), url = s.movies.seerr.url;
        const feed = url ? source.getJsonState<{ baselineId: number; cursor: string }>(tvSeerrFeedKey(seerrInstance(url))) : null;
        return { configured: syncConfigured(s), plexSectionId: s.tv.plexSectionId,
          baselineId: feed?.baselineId ?? null, cursor: feed?.cursor ?? null };
      },
      latestSync: () => {
        const job = source.latestJobByType("tv_sync");
        return job && { jobId: job.id, status: job.status };
      },
    })),
    bindPrivate(routes.list, operations.listTvRequests, (_, input) => {
      const evidence = adminEvidence(source);
      return {
        input, dependencies: { requests: limit => tv.requests().slice(0, limit).map(evidence.read) },
        present: result => ({ items: result.items.map(evidence.present) }),
      };
    }),
    bindPrivate(routes.get, operations.getTvRequest, (_, input) => {
      const evidence = adminEvidence(source);
      return {
        input, dependencies: { read: id => {
          const request = tv.requestById(id);
          return request ? evidence.read(request) : null;
        } },
        present: evidence.present,
      };
    }),
    bind(routes.sync, operations.syncTv, () => sync({})),
    bind(routes.backfill, operations.backfillTv, (_, { backfillRequestIds }) => sync({ backfillRequestIds: [...backfillRequestIds] })),
    bind(routes.retry, operations.retryTv, () => ({
      transaction: run => source.transaction(run),
      request: id => {
        const request = tv.requestById(id);
        return request ? recovery(source, request) : null;
      },
    })),
  ];
}
