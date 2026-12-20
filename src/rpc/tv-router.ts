import { failureMessage } from "../job-outcome";
import { randomUUID } from "node:crypto";
import { z } from "zod";
import { defineMethod, defineRouter } from "./framework";
import { RpcError, type RpcContext } from "./shared";
import { seerrInstance } from "../media/seerr";
import { tvCatalogEntrySchema } from "../tv/types";
import { tvSeerrFeedKey } from "../tv/sync";
import { ensurePresentIntent } from "../media/retention-service";
import { configuredTvCatalog, TvCatalogError, tvSearchResultSchema, tvSeriesDetailsSchema, tvSpecialEpisodeKeySchema, tvSpecialSchema, type TvCatalog } from "../tv/catalog";
import { nativeTvRequestScope, nativeTvRequestSeasonNumbers, requestTvSelection, tvRequestSelectionSchema, withdrawTvRequest } from "../tv/service";
import { tvRequestProgress, tvRequestProgressSchema } from "../tv/request-progress";
import type { Access } from "../runtime/store-ports";

export type TvStores = Access<"tv" | "getJobs" | "retention" | "getSettings" | "createJob"
  | "getJobStatuses" | "transaction" | "tvRetention" | "admit" | "getJsonState" | "latestJobByType">
  & Parameters<typeof requestTvSelection>[0]
  & Parameters<typeof withdrawTvRequest>[0]
  & Parameters<typeof ensurePresentIntent>[0];

const id = z.number().int().positive();
const empty = z.object({}).strict();
const view = z.object({
  requestId: id, targetId: id, entryId: id, externalRequestId: id.nullable(),
  entry: tvCatalogEntrySchema, requestedEpisodes: z.number().int().nonnegative(),
  availableEpisodes: z.number().int().nonnegative(), futureEpisodes: z.number().int().nonnegative(),
  withdrawn: z.boolean(), intentionallyAbsent: z.boolean(),
  seasonNumbers: z.array(z.number().int().nonnegative()),
  specialEpisodeKeys: z.array(tvSpecialEpisodeKeySchema),
  progress: tvRequestProgressSchema,
  acquisitions: z.array(z.object({ id, jobId: id.nullable(), status: z.string(), error: z.string().nullable(), reason: z.string(), decision: z.unknown() })),
  events: z.array(z.object({ stage: z.string(), message: z.string(), createdAt: z.string() })),
});
type EpisodeLookup = Access<"getSettings"> & {
  readonly tv: Pick<Access<"tv">["tv"], "visibleShowId" | "publishedEpisodeKeys" | "requestedEpisodeKeys">;
};
type SyncQueue = Access<"getSettings" | "createJob">;
type RequestCards = Access<"getJobStatuses"> & { readonly tv: Pick<Access<"tv">["tv"], "requestCards"> };
type RequestList = RequestReads & { readonly tv: Pick<Access<"tv">["tv"], "requests"> };
type RequestReads = Access<"getJobs"> & {
  readonly retention: Pick<Access<"retention">["retention"], "get">;
  readonly tv: Pick<Access<"tv">["tv"], "requestById" | "target" | "entry" | "wantedEpisodeIds" | "activeEpisodes"
    | "acquisitions" | "requestHistory" | "events" | "origins" | "requestDownloadObservations" | "publishingEpisodeIds">;
};

function requestView(ctx: RpcContext<RequestReads>, requestId: number, userSafe = false, detail = false): z.input<typeof view> {
  const repo = ctx.repo.tv, request = repo.requestById(requestId);
  if (!request) throw new RpcError(-32602, "TV request not found");
  const target = repo.target(request.target_id)!;
  const entry = repo.entry(target.entry_id)!;
  const requestedIds = new Set(repo.wantedEpisodeIds(requestId));
  const episodes = entry.episodes.filter(episode=>requestedIds.has(episode.id));
  const active = new Set(repo.activeEpisodes(target.id).map((episode) => episode.episode_id));
  const all = repo.acquisitions(target.id);
  const own = repo.requestHistory(all,request);
  const acquisitions = userSafe ? own : all;
  const jobs = ctx.repo.getJobs(acquisitions.flatMap(a => a.job_id ? [a.job_id] : []));
  const jobStatuses = new Map([...jobs].map(([id, job]) => [id, job.status] as const));
  const acquisitionIds = new Set(acquisitions.map((a) => a.id));
  const events = repo.events(target.id);
  const scope = nativeTvRequestScope(request);
  return { requestId, targetId: target.id, entryId: entry.id,
    externalRequestId: userSafe ? null : repo.origins().find((origin) => origin.requestId === requestId)?.externalRequestId ?? null,
    entry, progress: tvRequestProgress({ episodes, available: active, events, jobStatuses,
      acquisitions: own,
      readTransfers: detail ? ids => repo.requestDownloadObservations(ids) : undefined,
      readPublishingEpisodes: detail ? ids => repo.publishingEpisodeIds(ids) : undefined }),
    requestedEpisodes: episodes.length, availableEpisodes: episodes.filter((episode) => active.has(episode.id)).length,
    futureEpisodes: episodes.filter((episode) => !episode.airDate || Date.parse(episode.airDate) > Date.now()).length,
    withdrawn: request.withdrawn_at !== null,
    specialEpisodeKeys: scope?.specialEpisodeKeys ?? [],
    seasonNumbers: nativeTvRequestSeasonNumbers(scope) ?? [...new Set(episodes.flatMap((ep) => ep.numbering
      .filter((n) => n.scheme === "tvdb:aired" && n.season !== null).map((n) => n.season!)))].sort((a, b) => a - b),
    intentionallyAbsent: !requestedIds.size || ctx.repo.retention.get({ namespace: "tv-target", id: String(target.id) })?.desiredPresence === "evicted",
    acquisitions: acquisitions.map((acquisition) => {
      const job = acquisition.job_id ? jobs.get(acquisition.job_id) : null;
      return { id: acquisition.id, jobId: acquisition.job_id, status: job?.status ?? "unknown", reason: acquisition.reason,
        error: job && (!userSafe || acquisition.request_id === requestId) ? failureMessage(job) : null,
        decision: !userSafe && acquisition.decision_json ? JSON.parse(acquisition.decision_json) as unknown : null };
    }), events: events.filter((event) => !userSafe || (event.acquisitionId !== null && acquisitionIds.has(event.acquisitionId)))
      .map((event) => ({ stage: event.stage, message: userSafe ? `TV acquisition: ${event.stage}` : event.message, createdAt: event.createdAt })),
  };
}
function sync(ctx: RpcContext<SyncQueue>, payload = {}) {
  const settings = ctx.repo.getSettings();
  if (!settings.movies.seerr.url || !settings.movies.seerr.apiKey || !settings.tv.sonarrUrl || !settings.tv.sonarrApiKey ||
      !settings.tv.managedRoot || !settings.tv.plexSectionId || !settings.tv.plexViewPath)
    throw new RpcError(-32602, "Configure Seerr, Sonarr and the isolated TV library first");
  return { jobId: ctx.repo.createJob({ type: "tv_sync", payload, idempotencyKey: `tv-sync:${randomUUID()}`, maxAttempts: 3 }).id };
}
function owned(ctx: RpcContext<{ readonly tv: Pick<Access<"tv">["tv"], "requestById"> }>, requestId: number) {
  const request = ctx.repo.tv.requestById(requestId);
  if (!request || request.user_id !== ctx.session!.user_id) throw new RpcError(-32003, "TV request not found");
  return request;
}
function catalogFailure(error: unknown): never {
  if (error instanceof TvCatalogError) throw new RpcError(-32602, error.message, { error: "tv_catalog_unavailable", reason: error.kind });
  throw error;
}
export function createTvRouter(services: { catalog?: TvCatalog } = {}) {
  const catalog = (ctx: RpcContext<Access<"getSettings">>) => services.catalog ?? configuredTvCatalog(ctx.repo.getSettings());
  const configured = (ctx: RpcContext<Access<"getSettings">>) => !!(services.catalog || ctx.repo.getSettings().movies.tmdbAccessToken.trim());
  return defineRouter({
  search: defineMethod({ auth: "user", readOnly: true, summary: "Discover TV works using the shared TMDB credential.",
    paramsSchema: z.object({ query: z.string().trim().min(1).max(200) }).strict(),
    resultSchema: z.object({ configured: z.boolean(), unavailableReason: z.string().nullable(), results: z.array(tvSearchResultSchema) }),
    async handler(ctx: RpcContext<Access<"getSettings">>, p) {
      try { return { configured: configured(ctx), unavailableReason: null, results: await catalog(ctx).search(p.query) }; }
      catch (error) {
        if (!(error instanceof TvCatalogError)) throw error;
        return { configured: configured(ctx), unavailableReason: error.message, results: [] };
      }
    } }),
  details: defineMethod({ auth: "user", readOnly: true, summary: "Read a TV work, canonical seasons, and individually requestable specials.",
    paramsSchema: z.object({ tmdbId: id }).strict(),
    resultSchema: z.object({ configured: z.boolean(), unavailableReason: z.string().nullable(), series: tvSeriesDetailsSchema.nullable(),
      showId: id.nullable(), seasons: z.array(z.object({ number: z.number(), available: z.number(), requested: z.boolean() })),
      specials: z.array(tvSpecialSchema.extend({ available: z.boolean(), requested: z.boolean() })) }),
    async handler(ctx: RpcContext<EpisodeLookup>, p) {
      const showId = ctx.repo.tv.visibleShowId(p.tmdbId, ctx.session!.user_id);
      try {
        const series = await catalog(ctx).details(p.tmdbId);
        const episodes = series.episodeKeysBySeason ?? new Map<number, string[]>();
        const keys = [...new Set([...episodes.values()].flat().concat((series.specials ?? []).map(special => special.episodeKey)))];
        const available = ctx.repo.tv.publishedEpisodeKeys(keys), requested = ctx.repo.tv.requestedEpisodeKeys(keys);
        const seasons = [...episodes].map(([number, keys]) => {
          const missing = keys.filter(key => !available.has(key));
          return { number, available: keys.length - missing.length,
            requested: missing.length > 0 && missing.every(key => requested.has(key)) };
        });
        const specials = (series.specials ?? []).map(special => ({ ...special,
          available: available.has(special.episodeKey), requested: requested.has(special.episodeKey) }));
        return { showId, seasons, specials, configured: configured(ctx), unavailableReason: series.seasons.find((s) => s.unavailableReason)?.unavailableReason ??
          (series.seasons.length ? null : "No canonical TVDB seasons are available for this work."), series };
      } catch (error) {
        if (!(error instanceof TvCatalogError)) throw error;
        return { showId, seasons: [], specials: [], configured: configured(ctx), unavailableReason: error.message, series: null };
      }
    } }),
  request: defineMethod({ auth: "user", summary: "Request whole canonical regular seasons and/or exact verified TVDB specials.",
    paramsSchema: tvRequestSelectionSchema,
    resultSchema: z.object({ request: view }),
    async handler(ctx: RpcContext<TvStores>, p) {
      try {
        const requested = await requestTvSelection(ctx.repo, catalog(ctx), ctx.session!.user_id, p);
        return { request: requestView(ctx, requested.requestId, true) };
      } catch (error) { return catalogFailure(error); }
    } }),
  myRequests: defineMethod({ auth: "user", readOnly: true, summary: "Read only the current user's TV requests and safe progress.",
    paramsSchema: empty, resultSchema: z.object({ requests: z.array(view) }),
    handler: (ctx: RpcContext<RequestList>) => ({ requests: ctx.repo.tv.requests(ctx.session!.user_id).map((request) => requestView(ctx, request.id, true)) }) }),
  requestCards: defineMethod({ auth: "user", readOnly: true, summary: "Read compact TV cards without hydrating episodes or job histories.",
    paramsSchema: empty, resultSchema: z.object({ requests: z.array(z.object({
      requestId: id, entryId: id, entry: tvCatalogEntrySchema.pick({ key: true, title: true, year: true, posterUrl: true, tmdbId: true }),
      requestedEpisodes: z.number(), availableEpisodes: z.number(), futureEpisodes: z.number(),
      intentionallyAbsent: z.boolean(), seasonNumbers: z.array(z.number()),
      acquisitions: z.array(z.object({ status: z.string() })),
    })) }),
    handler(ctx: RpcContext<RequestCards>) {
      const cards = ctx.repo.tv.requestCards(ctx.session!.user_id);
      const jobs = ctx.repo.getJobStatuses(cards.flatMap(c => c.latestJobId === null ? [] : [c.latestJobId]));
      return { requests: cards.map(c => ({
        requestId: c.requestId, entryId: c.entryId,
        entry: { key: c.key, title: c.title, year: c.year, posterUrl: c.posterUrl, tmdbId: c.tmdbId },
        requestedEpisodes: c.requestedEpisodes, availableEpisodes: c.availableEpisodes, futureEpisodes: c.futureEpisodes,
        intentionallyAbsent: Boolean(c.evicted),
        seasonNumbers: (JSON.parse(c.seasons) as (number | null)[]).filter((n): n is number => n !== null).sort((a,b) => a-b),
        acquisitions: c.latestJobId === null ? [] : [{ status: jobs.get(c.latestJobId) ?? "unknown" }],
      })) };
    } }),
  myRequest: defineMethod({ auth: "user", readOnly: true, summary: "Read one of the current user's TV requests.",
    paramsSchema: z.object({ requestId: id }).strict(), resultSchema: z.object({ request: view }),
    handler(ctx: RpcContext<RequestReads>, p) { owned(ctx, p.requestId); return { request: requestView(ctx, p.requestId, true, true) }; } }),
  withdraw: defineMethod({ auth: "user", summary: "Withdraw only the current user's request, preserving media and other demand.",
    paramsSchema: z.object({ requestId: id }).strict(), resultSchema: z.object({ request: view }),
    handler(ctx: RpcContext<TvStores>, p) { owned(ctx, p.requestId); withdrawTvRequest(ctx.repo, p.requestId); return { request: requestView(ctx, p.requestId, true) }; } }),
  retryMyRequest: defineMethod({ auth: "user", summary: "Search missing aired episodes in the current user's active request; optionally scope to one episode.",
    paramsSchema: z.object({ requestId: id, episodeId: id.optional() }).strict(), resultSchema: z.object({ request: view }),
    handler(ctx: RpcContext<TvStores>, p) {
      const request = owned(ctx, p.requestId);
      if (request.withdrawn_at) throw new RpcError(-32602, "This request has been withdrawn");
      return ctx.repo.transaction(() => {
        ctx.repo.tvRetention.restoreDemand(request.target_id, p.episodeId === undefined ? ctx.repo.tv.requestedEpisodeIds(p.requestId) : [p.episodeId]);
        ensurePresentIntent(ctx.repo, { namespace: "tv-target", id: String(request.target_id) }, "User explicitly resumed their TV request");
        const queued = ctx.repo.admit({kind:"tv",requestId:p.requestId,reason:"recovery",seasons:true,
          episodes:p.episodeId === undefined ? undefined : [p.episodeId]});
        if (p.episodeId !== undefined && !queued.primary)
          throw new RpcError(-32602, "Only missing, aired episodes in this request can be searched");
        return { request: requestView(ctx, p.requestId, true, true) };
      });
    } }),
  status: defineMethod({ auth: "admin", readOnly: true, summary: "Inspect independent TV acquisition and its no-backfill activation boundary.",
    paramsSchema: empty,
    resultSchema: z.object({ configured: z.boolean(), plexSectionId: z.string(), baselineId: z.number().nullable(), cursor: z.string().nullable(),
      lastSync: z.object({ jobId: id, status: z.string() }).nullable() }),
    handler(ctx: RpcContext<Access<"getSettings" | "getJsonState" | "latestJobByType">>) {
      const settings = ctx.repo.getSettings(), tv = settings.tv;
      const feed = settings.movies.seerr.url ? ctx.repo.getJsonState<{ baselineId: number; cursor: string }>(tvSeerrFeedKey(seerrInstance(settings.movies.seerr.url))) : null;
      const job = ctx.repo.latestJobByType("tv_sync");
      return { configured: !!(tv.sonarrUrl && tv.sonarrApiKey && tv.managedRoot && tv.plexSectionId && tv.plexViewPath &&
        settings.movies.seerr.url && settings.movies.seerr.apiKey), plexSectionId: tv.plexSectionId,
        baselineId: feed?.baselineId ?? null, cursor: feed?.cursor ?? null, lastSync: job ? { jobId: job.id, status: job.status } : null };
    } }),
  list: defineMethod({ auth: "admin", readOnly: true, summary: "Read actual independent TV requests, episode coverage and acquisition evidence.",
    paramsSchema: z.object({ limit: z.number().int().min(1).max(100).default(25) }).strict(), resultSchema: z.object({ items: z.array(view) }),
    handler: (ctx: RpcContext<RequestList>, p) => ({ items: ctx.repo.tv.requests().slice(0, p.limit).map((request) => requestView(ctx, request.id)) }) }),
  get: defineMethod({ auth: "admin", readOnly: true, summary: "Inspect one independent TV request.",
    paramsSchema: z.object({ requestId: id }).strict(), resultSchema: view,
    handler: (ctx: RpcContext<RequestReads>, p) => requestView(ctx, p.requestId) }),
  sync: defineMethod({ auth: "admin", summary: "Consume new approved Seerr TV requests; activation never downloads existing requests.",
    paramsSchema: empty, resultSchema: z.object({ jobId: id }), handler: (ctx: RpcContext<SyncQueue>) => sync(ctx) }),
  backfill: defineMethod({ auth: "admin", summary: "Explicitly acquire all episodes in approved seasons from historical Seerr TV requests, retaining future intent.",
    paramsSchema: z.object({ backfillRequestIds: z.array(id).min(1).max(5) }).strict(),
    resultSchema: z.object({ jobId: id }), handler: (ctx: RpcContext<SyncQueue>, p) => sync(ctx, p) }),
  retry: defineMethod({ auth: "admin", summary: "Explicitly re-request/recover TV seasons without deleting current episodes or seed data.",
    paramsSchema: z.object({ requestId: id }).strict(), resultSchema: z.object({ jobId: id }),
    handler(ctx: RpcContext<TvStores>, p) {
      const request = ctx.repo.tv.requestById(p.requestId);
      if (!request || request.withdrawn_at) throw new RpcError(-32602, "Active TV request not found");
      return ctx.repo.transaction(() => {
        ctx.repo.tvRetention.restoreDemand(request.target_id, ctx.repo.tv.requestedEpisodeIds(p.requestId));
        ensurePresentIntent(ctx.repo, { namespace: "tv-target", id: String(request.target_id) }, "Administrator explicitly re-requested TV seasons");
        const queued = ctx.repo.admit({kind:"tv",requestId:p.requestId,reason:"recovery",seasons:true});
        if (!queued.primary) throw new RpcError(-32602, "All aired requested episodes are already available");
        return { jobId: queued.primary.acquisition.jobId };
      });
    } }),
  });
}
export const tvRouter = createTvRouter();
