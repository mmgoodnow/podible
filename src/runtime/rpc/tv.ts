import { methods } from "@podible/application/capabilities";
import { withdrawal } from "./video-inputs";
import type { LibraryStore } from "../../db/library-store";
import { episodeDemand, readTvClaims } from "../../db/lifecycle/publication-reads";
import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import { settings as configuration } from "../persistence/accounts";
import { testRequests } from "../persistence/books";
import { retention, tvRetention } from "../persistence/lifecycle";
import { tv as shows, videoProgress } from "../persistence/video";
import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { z } from "zod";
import * as operations from "../../application/tv";
import { ensurePresentIntent } from "../../media/retention-service";
import { seerrInstance } from "../../media/seerr";
import { tvRouter } from "../../rpc/tv-router";
import { configuredTvCatalog, TvCatalogError, tvSearchResultSchema, tvSeriesDetailsSchema,
  tvSpecialSchema, type TvCatalog } from "../../tv/catalog";
import { episodeStates, tvRequestProgress } from "../../tv/request-progress";
import { nativeTvRequestScope, nativeTvRequestSeasonNumbers, requestTvSelection, withdrawTvRequest } from "../../tv/service";
import { tvSeerrFeedKey } from "../../tv/sync";
import { tvCatalogEntrySchema, type TvRequest } from "../../tv/types";
import { bind, bindPrivate, type RpcServices } from "./binding";
import { viewerIdentity } from "./viewer";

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
function progressReads(db: Database, jobs: LibraryStore, binding: FamilyIdentity<"tv">) {
  const tv = shows(db);
  const presence = retention(db);
  return {
    progress: (ids:number[]) => videoProgress(db, "tv", ids),
    retention: methods(presence, "get"),
    tv: {
      ...methods(tv, "target", "entry"),
      claims: (requests: TvRequest[]) => readTvClaims(db, { requestIds: requests.map(r => r.id) }, binding),
      ...methods(tv, "acquisitions", "requestHistory", "events", "origins",
        "requestDownloadObservations", "publishingEpisodeIds"),
    },
  };
}

function requestFacts(source: ReturnType<typeof progressReads>, request: TvRequest, detail: boolean,
  decisions?: Map<number, unknown>, claims = source.tv.claims([request])): operations.RequestFacts {
  const { tv } = source;
  const requestId = request.id;
  const target = tv.target(request.target_id)!;
  const entry = tv.entry(target.entry_id)!;
  const items = claims.get(requestId) ?? [];
  const requested = new Set(items.map(item => item.episode_id));
  const episodes = entry.episodes.filter(episode => requested.has(episode.id));
  const available = new Set(items.flatMap(i => i.version_id === null ? [] : [i.episode_id]));
  const all = tv.acquisitions(target.id);
  const own = tv.requestHistory(all, request);
  const acquisitions = decisions ? all : own;
  const relevant = new Set(items.map(i => i.attempt_id));
  const work = all.filter(a => relevant.has(a.id));
  const progress = source.progress([...new Set([...acquisitions, ...work].map(a => a.id))]);
  const jobStatuses = new Map([...progress].map(([id, row]) => [id, row.status] as const));
  const ids = new Set(acquisitions.map(a => a.id));
  const events = tv.events(target.id);
  const scope = nativeTvRequestScope(request);
  return {
    requestId, targetId: target.id, entryId: entry.id, entry: tvCatalogEntrySchema.parse({ ...entry, episodes }),
    externalRequestId: decisions ? tv.origins().find(origin => origin.requestId === requestId)?.externalRequestId : undefined,
    withdrawn: request.withdrawn_at !== null, hasDemand: requested.size > 0,
    evicted: requested.size > 0 && source.retention.get({ namespace: "tv-target", id: String(target.id) })?.desiredPresence === "evicted",
    seasonNumbers: nativeTvRequestSeasonNumbers(scope), specialEpisodeKeys: scope?.specialEpisodeKeys,
    seasons: [...new Set(episodes.flatMap(ep => ep.numbering.flatMap(n =>
      n.scheme === "tvdb:aired" && n.season !== null ? [n.season] : [])))].sort((a,b) => a-b),
    progress: tvRequestProgress({
      episodes, items, available, events, jobStatuses, acquisitions: work,
      readTransfers: detail ? ids => tv.requestDownloadObservations(ids) : undefined,
      readPublishingEpisodes: detail ? ids => tv.publishingEpisodeIds(ids) : undefined,
    }),
    acquisitions: acquisitions.map(a => {
      const current = progress.get(a.id);
      if (decisions && a.decision_json) decisions.set(a.id, JSON.parse(a.decision_json));
      return {
        id: a.id, jobId: null, status: current?.status ?? "unknown", reason: a.reason,
        error: current && (decisions || a.request_id === requestId) ? current.error : null,
      };
    }),
    events: events.filter(event => decisions || (event.acquisitionId !== null && ids.has(event.acquisitionId)))
      .map(({ stage, createdAt, message }) => ({ stage, createdAt, message: decisions ? message : undefined })),
  };
}

function adminEvidence(source: ReturnType<typeof progressReads>) {
  const decisions = new Map<number, unknown>();
  return {
    read: (request: TvRequest) => requestFacts(source, request, false, decisions),
    page(requests: TvRequest[]) {
      const claims = source.tv.claims(requests);
      return requests.map(request => requestFacts(source, request, false, decisions, claims));
    },
    present: (view: operations.RequestView) => ({
      ...view, acquisitions: view.acquisitions.map(a => ({ ...a, decision: decisions.get(a.id) ?? null })),
    }),
  };
}

export function bindings(db: Database, jobs: LibraryStore, options: { catalog?: TvCatalog } = {}, itemServices?: RpcServices["itemServices"]) {
  const beforeWrite = jobs.writeFence(db);
  const tv = shows(db, beforeWrite);
  const config = configuration(db, beforeWrite);
  const presence = retention(db, beforeWrite);
  const seasons = tvRetention(db, beforeWrite);
  const removal = withdrawal(db, jobs);
  const progress = () => progressReads(db, jobs, viewerIdentity(itemServices, "tv"));
  const intent = {
    transaction: jobs.transaction.bind(jobs),
    retention: methods(presence, "get", "request"),
  };
  const selection = (binding: FamilyIdentity<"tv">) => ({
    ...intent, admit: jobs.admit.bind(jobs),
    tvRetention: methods(seasons, "restoreDemand"),
    getSettings: config.ensureSettings.bind(config),
    testRequests: methods(testRequests(db, jobs), "mark", "adopt"),
    tv: {
      entries: tv.entries.bind(tv),
      publishedEpisodeKeys: (keys: Iterable<string>) => tv.publishedEpisodeKeys(keys, binding),
      ...methods(tv, "requestedEpisodeKeys", "requests", "requestById", "requestedEpisodes",
        "wantedEpisodeIds", "target", "entry", "recordSelection", "claimGeneration", "missingEpisodes"),
    },
  });
  const { routes } = tvRouter;
  const settings = () => config.readSettings() ?? defaultSettings();
  function discovery() {
    let snapshot: AppSettings | undefined;
    const current = () => snapshot ??= settings();
    return {
      catalog: () => options.catalog ?? configuredTvCatalog(current()),
      configured: () => Boolean(options.catalog || current().movies.tmdbAccessToken.trim()),
    };
  }
  function recovery(request: TvRequest, episodeId?: number) {
    const { id: requestId, target_id: targetId } = request;
    const episodes = episodeId === undefined ? undefined : [episodeId];
    return {
      withdrawn: Boolean(request.withdrawn_at),
      restoreDemand: () => { seasons.restoreDemand(targetId, episodes ?? tv.requestedEpisodeIds(requestId)); },
      ensurePresent: (reason: string) => { ensurePresentIntent(intent, { namespace: "tv-target", id: String(targetId) }, reason); },
      admitRecovery: () => jobs.admit({ kind: "tv", requestId, reason: "recovery", seasons: true, episodes })
        .primary?.acquisition.key ?? null,
    };
  }
  const sync = (payload: { backfillRequestIds?: number[] }) => ({
    configured: () => syncConfigured(config.ensureSettings()),
    enqueue: (idempotencyKey: string) => jobs.schedule({ type: "tv_sync", payload, idempotencyKey, maxAttempts: 3 }).id,
  });
  function mine<T>(userId: number, project: (request: TvRequest, reads: ReturnType<typeof progress>) => T) {
    return (id: number) => {
      const request = tv.requestById(id);
      return request?.user_id === userId ? project(request, progress()) : null;
    };
  }

  return [
    bind(routes.search, operations.searchTv, () => {
      const { catalog, configured } = discovery();
      return { configured, search: query => catalogResult(async () => tvSearchResultSchema.array().parse(await catalog().search(query))) };
    }),
    bind(routes.details, operations.tvDetails, ({ userId }) => {
      const binding = viewerIdentity(itemServices, "tv");
      const { catalog, configured } = discovery();
      return {
        configured,
        visibleShowId: id => tv.visibleShowId(id, userId, binding),
        details: id => catalogResult(async () => {
          const details = await catalog().details(id);
          return {
            ...tvSeriesDetailsSchema.parse(details),
            specials: tvSpecialSchema.array().optional().parse(details.specials),
            episodeKeysBySeason: new Map(Array.from(details.episodeKeysBySeason ?? [], ([n, keys]) => [n, [...keys]])),
          };
        }),
        published: keys => tv.publishedEpisodeKeys(keys, binding),
        requested: keys => episodeDemand(db, userId, keys),
      };
    }),
    bind(routes.request, operations.requestTv, ({ userId }) => ({
      requestSelection: input => catalogResult(async () => {
        const binding = viewerIdentity(itemServices, "tv");
        const { requestId } = await requestTvSelection(selection(binding), discovery().catalog(), userId, input);
        return requestFacts(progressReads(db, jobs, binding), tv.requestById(requestId)!, false);
      }),
    })),
    bind(routes.myRequests, operations.myTvRequests, ({ userId }) => ({
      mine: () => {
        const reads = progress();
        const requests = tv.requests(userId);
        const claims = reads.tv.claims(requests);
        return requests.map(request => requestFacts(reads, request, false, undefined, claims));
      },
    })),
    bind(routes.requestCards, operations.myTvRequestCards, ({ userId }) => ({
      cards: () => {
        const cards = tv.requestCards(userId, viewerIdentity(itemServices, "tv"));
        const progress = videoProgress(db,"tv",[...new Set(cards.flatMap(c =>
          [c.latestAcquisitionId, ...c.items.map(item => item.attempt_id)].filter((id): id is number => id !== null)))]);
        const statuses = new Map([...progress].map(([id,row])=>[id,row.status]));
        return cards.map(({ latestAcquisitionId, evicted, seasons, items, ...card }) => ({
          ...card, episodeStates: episodeStates(items, statuses),
          evicted: Boolean(evicted), seasons: z.array(z.number().nullable()).parse(JSON.parse(seasons)),
          latestStatus: latestAcquisitionId === null ? null : statuses.get(latestAcquisitionId) ?? "unknown",
        }));
      },
    })),
    bind(routes.myRequest, operations.myTvRequest, ({ userId }) => ({
      mine: mine(userId, (request, reads) => requestFacts(reads, request, true)),
    })),
    bind(routes.withdraw, operations.withdrawTv, ({ userId }) => ({
      mine: mine(userId, ({ id }, reads) => ({
        withdraw: () => { withdrawTvRequest(removal, id); },
        read: () => requestFacts(reads, tv.requestById(id)!, false),
      })),
    })),
    bind(routes.retryMyRequest, operations.retryMyTvRequest, ({ userId }, { episodeId }) => ({
      transaction: run => jobs.transaction(run),
      mine: mine(userId, (request, reads) => ({
        ...recovery(request, episodeId),
        read: () => requestFacts(reads, tv.requestById(request.id)!, true),
      })),
    })),
    bind(routes.status, operations.tvStatus, () => ({
      feed: () => {
        const s = settings(), url = s.movies.seerr.url;
        const feed = url ? config.getJsonState<{ baselineId: number; cursor: string }>(tvSeerrFeedKey(seerrInstance(url))) : null;
        return { configured: syncConfigured(s), plexSectionId: s.tv.plexSectionId,
          baselineId: feed?.baselineId ?? null, cursor: feed?.cursor ?? null };
      },
      latestSync: () => {
        const job = jobs.latestJobByType("tv_sync");
        return job && { jobId: job.id, status: job.status };
      },
    })),
    bindPrivate(routes.list, operations.listTvRequests, (_, input) => {
      const evidence = adminEvidence(progress());
      return {
        input, dependencies: { requests: limit => evidence.page(tv.requests().slice(0, limit)) },
        present: result => ({ items: result.items.map(evidence.present) }),
      };
    }),
    bindPrivate(routes.get, operations.getTvRequest, (_, input) => {
      const evidence = adminEvidence(progress());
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
      transaction: run => jobs.transaction(run),
      request: id => {
        const request = tv.requestById(id);
        return request ? recovery(request) : null;
      },
    })),
  ];
}
