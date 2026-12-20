import { z } from "zod";
import { createHash } from "node:crypto";
import type { JobRow } from "../app-types";
import { seerrDemand, seerrInstance } from "../media/seerr";
import { ensurePresentIntent } from "../media/retention-service";
import type { Stores, Settings } from "../runtime/capabilities";
import { assertActive, log, type LogSink } from "@podible/application/capabilities";
import { providerStep, type ProviderContext } from "@podible/application/providers";
import { enrichAnimeEntry, type AnimeCatalogProjection } from "./anime";
import { SonarrCatalog, MissingSonarrSeries } from "./sonarr";
import { approvedSeerrTv, selectedSeerrTvSeasons, SeerrTvClient, TvUpstreamError, type SeerrTvRequest, type SeerrTvSource, type SeerrTvSeason } from "./upstream";
import type { TvCatalogEntry } from "./types";
import type { Access } from "../runtime/store-ports";
import { configuredTvCatalog, canonicalTvSeasons, TvCatalogError, type TvCatalog } from "./catalog";
import { nativeTvRequestScope, refreshNativeTvRequests } from "./service";
import { EpisodeMappingError, episodeMappingDecisionSchema, mapRequestedEpisodes, type EpisodeMappingResearch } from "./episode-crosswalk";
import { createEpisodeMappingResearch } from "./episode-mapping-agent";

type ArtworkContext = Stores<"tv" | "getJsonState" | "setJsonState" | "transaction"> & Settings & LogSink & ProviderContext;
type Context = ArtworkContext & Stores<"identity" | "tvRetention" | "retention" | "admit" | "getSettings"> & {
  tvSyncServices?: TvSyncServices;
  syncReceipts?: {
    research(key: string): unknown;
    recordResearch(key: string, value: z.infer<typeof episodeMappingDecisionSchema>[]): void;
  };
};

export const tvSyncPayloadSchema = z.object({
  backfillRequestIds: z.array(z.number().int().positive()).min(1).max(5).optional(),
}).strict();
const feedSchema = z.object({ baselineId: z.number().int().nonnegative(), cursor: z.string().datetime() });
const legacyOriginSourceSchema = z.object({ episodeLimit: z.number() });
const savedRequestVariantSchema = z.object({ request: z.object({ is4k: z.boolean() }) });
export function tvSeerrFeedKey(instance: string) { return `tv-seerr-feed:${instance}`; }
export function tvSeerrMappingKey(instance: string) { return `tv-seerr-season-mapping:${instance}`; }
export const tvSeerrMappingIssueSchema = z.object({
  requestId: z.number().int().positive(), title: z.string(), tmdbId: z.number().int().positive(),
  tvdbId: z.number().int().positive().nullable(), approvedSeasons: z.array(z.number().int().nonnegative()),
  catalogSeasons: z.array(z.number().int().nonnegative()), reason: z.string(),
  firstSeenAt: z.iso.datetime(), lastAttemptAt: z.iso.datetime(),
});
/** Server diagnostics plus retry intent, separate from a feed cursor or acquisition scope. */
export function tvSeerrMappingIssues(repo: Access<"getJsonState">, instance: string) {
  return z.array(tvSeerrMappingIssueSchema).parse(repo.getJsonState(tvSeerrMappingKey(instance)) ?? []);
}
export type TvSyncServices = {
  source: SeerrTvSource;
  fallbackCatalog?: Pick<TvCatalog, "resolve">;
  catalog: Pick<SonarrCatalog, "resolveSeerr"> & Partial<Pick<SonarrCatalog, "poster" | "instance">>;
  enrich: (entry: TvCatalogEntry) => Promise<AnimeCatalogProjection>;
  researchEpisodes?: EpisodeMappingResearch;
};

/** Backfill old, unchanged works without loading episodes or doing HTTP on Library reads. */
export async function hydrateMissingTvArtwork(ctx: ArtworkContext, supplied?: TvSyncServices["catalog"]) {
  const settings = ctx.getSettings();
  if (!settings.tv.sonarrUrl || !settings.tv.sonarrApiKey || (supplied && !supplied.poster)) return;
  let catalog: TvSyncServices["catalog"];
  try { catalog = supplied ?? new SonarrCatalog({ url: settings.tv.sonarrUrl, apiKey: settings.tv.sonarrApiKey }); }
  catch { log(ctx, "[tv-artwork] Sonarr artwork configuration unavailable; existing artwork retained"); return; }
  if (!catalog.poster || !catalog.instance) return;
  const configuration = JSON.stringify([settings.tv.sonarrUrl, settings.tv.sonarrApiKey]);
  const active = () => {
    assertActive(ctx);
    const current = ctx.getSettings();
    if (JSON.stringify([current.tv.sonarrUrl, current.tv.sonarrApiKey]) !== configuration)
      throw new Error("TV artwork connection changed during refresh");
  };
  const cursorKey = `tv-artwork-cursor:${catalog.instance}`;
  const cursor = ctx.repo.getJsonState<number>(cursorKey) ?? 0;
  const batch = ctx.repo.tv.missingArtwork(cursor, 3);
  for (const entry of batch) {
    active();
    const refs = entry.refs.filter(ref => ref.provider === "sonarr" && ref.instance === catalog.instance && /^[1-9]\d*$/.test(ref.id));
    let poster = null;
    if (refs.length === 1 && (entry.tvdbId || entry.tmdbId)) {
      try { poster = await catalog.poster({ sonarrSeriesId: Number(refs[0]!.id), tvdbId: entry.tvdbId, tmdbId: entry.tmdbId }); }
      catch { active(); log(ctx, `[tv-artwork] metadata unavailable for entry=${entry.id}; existing artwork retained`); }
    }
    ctx.repo.transaction(() => {
      active();
      if (poster) ctx.repo.tv.updateArtwork(entry, poster);
      ctx.repo.setJsonState(cursorKey, entry.id);
    });
  }
}

export function configuredTvSyncServices(ctx: Settings): TvSyncServices {
  const settings = ctx.getSettings();
  return { source: new SeerrTvClient(settings.movies.seerr),
    fallbackCatalog: settings.movies.tmdbAccessToken ? configuredTvCatalog(settings) : undefined,
    catalog: new SonarrCatalog({ url: settings.tv.sonarrUrl, apiKey: settings.tv.sonarrApiKey }), enrich: enrichAnimeEntry,
    researchEpisodes: createEpisodeMappingResearch(settings) };
}
export async function syncTvRequests(ctx: Context, job: JobRow,
  services?: TvSyncServices, nativeCatalog?: TvCatalog): Promise<"done"> {
  const input = tvSyncPayloadSchema.parse(JSON.parse(job.payload_json ?? "{}"));
  const settings = ctx.getSettings();
  if (!input.backfillRequestIds && settings.tv.sonarrUrl && settings.tv.sonarrApiKey)
    await hydrateMissingTvArtwork(ctx, services?.catalog ?? ctx.tvSyncServices?.catalog);
  if (!input.backfillRequestIds && ctx.repo.tv.requests().some((request) => !request.withdrawn_at && nativeTvRequestScope(request))) {
    const nativeConfiguration = () => JSON.stringify([
      ctx.getSettings().movies.tmdbAccessToken, ctx.getSettings().tv.sonarrUrl, ctx.getSettings().tv.sonarrApiKey,
    ]);
    const expected = nativeConfiguration();
    const assertCurrent = () => {
      assertActive(ctx);
      if (nativeConfiguration() !== expected) throw new Error("Native TV metadata configuration changed; start a new sync");
    };
    const result = await refreshNativeTvRequests(ctx.repo, nativeCatalog ?? configuredTvCatalog(settings), { assertActive: assertCurrent });
    assertCurrent();
    for (const error of result.errors) log(ctx, `[tv-native] request=${error.requestId} metadata unavailable: ${error.message}`);
  }
  // Native season metadata is independent of the optional Seerr ingestion bridge.
  const bridgeConfigured = services || ctx.tvSyncServices || (settings.tv.sonarrUrl && settings.tv.sonarrApiKey &&
    settings.tv.managedRoot && settings.tv.plexSectionId && settings.tv.plexViewPath);
  if (!settings.movies.seerr.url || !settings.movies.seerr.apiKey || !bridgeConfigured) {
    if (input.backfillRequestIds) throw new Error("Configure Seerr and the read-only TV bridge before requesting historical TV backfill");
    return "done";
  }
  services ??= ctx.tvSyncServices ?? configuredTvSyncServices(ctx);
  const instance = seerrInstance(settings.movies.seerr.url);
  const configuration = createHash("sha256").update(JSON.stringify([settings.tv, settings.movies.seerr, settings.movies.qualityPolicy])).digest("hex");
  const active = () => {
    assertActive(ctx);
    const now = ctx.getSettings();
    if (createHash("sha256").update(JSON.stringify([now.tv, now.movies.seerr, now.movies.qualityPolicy])).digest("hex") !== configuration)
      throw new Error("TV request configuration changed; start a new sync");
  };
  const savedFeed = ctx.repo.getJsonState(tvSeerrFeedKey(instance));
  const latest = savedFeed ? null : await providerStep(ctx, () => services.source.latest());
  active();
  const existing = savedFeed ?? ctx.repo.getJsonState(tvSeerrFeedKey(instance));
  const feed = existing ? feedSchema.parse(existing) : { baselineId: latest?.id ?? 0, cursor: new Date().toISOString() };
  if (!existing) ctx.repo.setJsonState(tvSeerrFeedKey(instance), feed);
  const changed = input.backfillRequestIds ? null : await providerStep(ctx, () => services.source.changes(feed.cursor));
  const requests: SeerrTvRequest[] = [];
  if (input.backfillRequestIds) {
    for (const id of [...new Set(input.backfillRequestIds)]) {
      const request = await providerStep(ctx, () => services.source.request(id));
      if (request.id !== id || !approvedSeerrTv(request)) throw new Error(`Seerr request ${id} is not approved TV`);
      requests.push(request);
    }
  } else {
    for (const request of changed!.requests)
      if (request.id > feed.baselineId || ctx.repo.tv.origins(instance, request.id).length) requests.push(request);
    // Re-read only known legacy origins outside the modified window, never unrelated request history.
    // The old field identifies a one-time migration; its value never limits season membership.
    const seen = new Set(requests.map((request) => request.id));
    const legacyIds = [...new Set(ctx.repo.tv.origins(instance)
      .filter((origin) => legacyOriginSourceSchema.safeParse(origin.source).success).map((origin) => origin.externalRequestId))].sort((a, b) => a - b);
    for (const id of legacyIds) {
      if (seen.has(id)) continue;
      const request = await providerStep(ctx, () => services.source.request(id));
      if (request.id !== id) throw new Error(`Seerr request ${id} returned a different identity`);
      requests.push(request);
    }
  }
  if (!input.backfillRequestIds) {
    const seen = new Set(requests.map(request => request.id));
    // Metadata-only retries. Advancing the feed must not forget a genuinely unresolved approval.
    const pending = tvSeerrMappingIssues(ctx.repo, instance).filter(issue => !seen.has(issue.requestId))
      .sort((a, b) => a.lastAttemptAt.localeCompare(b.lastAttemptAt) || a.requestId - b.requestId).slice(0, 8);
    for (const issue of pending) {
      let request: SeerrTvRequest;
      try { request = await services.source.request(issue.requestId); }
      catch (error) {
        if (!(error instanceof TvUpstreamError)) throw error;
        active();
        ctx.repo.setJsonState(tvSeerrMappingKey(instance), tvSeerrMappingIssues(ctx.repo, instance).map(item =>
          item.requestId === issue.requestId ? { ...item, lastAttemptAt: new Date().toISOString() } : item));
        log(ctx, `[tv-seerr] request=${issue.requestId} metadata unavailable${error.status ? ` (HTTP ${error.status})` : ""}; approved season mapping remains pending`);
        continue;
      }
      if (request.id !== issue.requestId) throw new Error("Deferred Seerr request returned another identity");
      requests.push(request);
    }
  }
  for (const request of requests) {
    active();
    if (!approvedSeerrTv(request)) {
      ctx.repo.setJsonState(tvSeerrMappingKey(instance), tvSeerrMappingIssues(ctx.repo, instance).filter(issue => issue.requestId !== request.id));
      continue;
    }
    const seasons = new Set(selectedSeerrTvSeasons(request));
    const defer = (reason: string, title: string, tvdbId: number | null, catalogSeasons: number[]) =>
      ctx.repo.transaction(() => {
        active();
        const previous = tvSeerrMappingIssues(ctx.repo, instance), now = new Date().toISOString();
        const issue = tvSeerrMappingIssueSchema.parse({ requestId: request.id, title, tmdbId: request.media.tmdbId,
          tvdbId, approvedSeasons: [...seasons], catalogSeasons,
          firstSeenAt: previous.find(item => item.requestId === request.id)?.firstSeenAt ?? now, lastAttemptAt: now,
          reason: `${reason} Approval retained; no partial request, ordinal remapping or download performed.` });
        ctx.repo.setJsonState(tvSeerrMappingKey(instance), [...previous.filter(item => item.requestId !== request.id), issue]);
        log(ctx, `[tv-seerr] request=${request.id} pending episode mapping`);
      });
    // An approved work need not exist in Sonarr. Never turn an ambiguous
    // identity, authentication error or provider outage into an alternate match.
    let catalog = await providerStep(ctx, async () => {
      try { return await services.catalog.resolveSeerr(request); }
      catch (error) {
        if (!(error instanceof MissingSonarrSeries)) throw error;
      }
      const { tmdbId, tvdbId } = request.media;
      if (!services.fallbackCatalog || !tvdbId) return null;
      try {
        const entry = await services.fallbackCatalog.resolve(tmdbId);
        if (entry.tvdbId !== tvdbId || entry.tmdbId !== tmdbId) return null;
        return canonicalTvSeasons(entry, tmdbId).entry;
      } catch (error) {
        if (!(error instanceof TvCatalogError)) throw error;
        return null;
      }
    });
    if (!catalog) {
      defer("No verified series match in Sonarr or the TV catalog.", `TV request #${request.id}`, request.media.tvdbId ?? null, []);
      continue;
    }
    const catalogSeasons = [...new Set(catalog.episodes.flatMap(episode => episode.numbering
      .filter(number => number.scheme === "tvdb:aired" && number.season !== null).map(number => number.season!)))].sort((a, b) => a - b);
    let selectedKeys: string[] | null = null, mappingProblem: string | null = null;
    if (services.source.season) {
      try {
        const metadata: SeerrTvSeason[] = [];
        for (const season of seasons) metadata.push(await providerStep(ctx, () => services.source.season!(request.media.tmdbId, season)));
        const previous = [...new Map([...(ctx.repo.tv.entryByKey(catalog.key)?.episodes ?? []), ...ctx.repo.tv.origins(instance, request.id)
          .flatMap(origin => ctx.repo.tv.entry(origin.entryId)?.episodes ?? [])].map(ep => [ep.key, ep])).values()];
        const mapped = await mapRequestedEpisodes({
          entry: catalog, tmdbId: request.media.tmdbId, seasons: [...seasons], metadata, previous,
          research: async input => {
            const fingerprint = createHash("sha256").update(JSON.stringify([configuration, instance, request.id, input])).digest("hex");
            const saved = ctx.syncReceipts?.research(fingerprint);
            if (saved !== undefined) return episodeMappingDecisionSchema.array().parse(saved);
            active();
            const decisions = await (services.researchEpisodes ?? createEpisodeMappingResearch(settings))(input);
            log(ctx, `[tv-episode-mapping] request=${request.id} researched ${decisions.length} episodes; ${decisions.filter(d => d.targetKey === null).length} unresolved`);
            active();
            ctx.syncReceipts?.recordResearch(fingerprint, episodeMappingDecisionSchema.array().parse(decisions));
            return decisions;
          },
        });
        catalog = mapped.entry; selectedKeys = mapped.selectedKeys;
      } catch (error) {
        if (!(error instanceof EpisodeMappingError)) throw error;
        mappingProblem = error.message;
      }
    } else if ([...seasons].some(season => !catalogSeasons.includes(season))) {
      mappingProblem = "Explicit provider episode mapping is required; season metadata is unavailable.";
    }
    if (mappingProblem) {
      defer(mappingProblem, catalog.title, catalog.tvdbId, catalogSeasons);
      continue;
    }
    const selected = catalog.episodes.filter((episode) => selectedKeys ? selectedKeys.includes(episode.key) : episode.numbering.some((number) =>
      number.scheme === "tvdb:aired" && number.season !== null && seasons.has(number.season)));
    if (!selected.length) throw new Error(`Seerr request ${request.id} has no explicitly mapped episodes in its approved seasons`);
    const origins = ctx.repo.tv.origins(instance, request.id);
    // Approval selects complete provider seasons, including future episodes, before work projection.
    const wantedKeys = new Set(selected.map((episode) => episode.key));
    const previousKeys = origins.flatMap((origin) => ctx.repo.tv.requestedEpisodes(origin.requestId).map((episode) => episode.key));
    if (previousKeys.some((key) => !wantedKeys.has(key)))
      throw new Error("Previously selected TV episodes no longer map to the approved seasons; retaining the existing scope");
    const projection = catalog.anime ? await services.enrich(catalog) : { entries: [catalog], warnings: [] };
    ctx.repo.transaction(() => {
      active();
      const {user,policy:defaultPolicy} = seerrDemand(ctx.repo.identity,instance,request,settings.movies.qualityPolicy);
      const covered = new Set<string>();
      for (const entry of projection.entries) {
        const episodeKeys = entry.episodes.filter((episode) => wantedKeys.has(episode.key)).map((episode) => episode.key);
        if (!episodeKeys.length) continue;
        for (const key of episodeKeys) { if (covered.has(key)) throw new Error("Anime projection assigned an episode to multiple works"); covered.add(key); }
        const oldOrigin = ctx.repo.tv.origins(instance, request.id).find((origin) => ctx.repo.tv.entry(origin.entryId)?.key === entry.key);
        const savedVariant = savedRequestVariantSchema.safeParse(oldOrigin?.source);
        if (savedVariant.success && savedVariant.data.request.is4k !== request.is4k)
          throw new Error("Seerr changed the resolution variant of a saved TV request");
        // A metadata refresh can expand a request, but changing defaults must not move it to another target.
        const savedTarget = oldOrigin && ctx.repo.tv.target(ctx.repo.tv.requestById(oldOrigin.requestId)!.target_id);
        const policy = savedTarget ? JSON.parse(savedTarget.policy_json) : defaultPolicy;
        const previouslyAired = new Set(oldOrigin ? ctx.repo.tv.requestedEpisodes(oldOrigin.requestId)
          .filter((episode) => episode.airDate && Date.parse(episode.airDate) <= Date.now()).map((episode) => episode.id) : []);
        const native = ctx.repo.tv.requestApproved({ userId: user.id, entry, policy, episodeKeys,
          origin: { instance, externalRequestId: request.id, source: { request, warnings: projection.warnings } } });
        // Replaying an origin is not a new user re-request after intentional eviction.
        if (!origins.length && !input.backfillRequestIds) ctx.repo.tvRetention.restoreDemand(native.targetId, native.episodeIds);
        const key = { namespace: "tv-target", id: String(native.targetId) };
        if (!ctx.repo.retention.get(key)) ensurePresentIntent(ctx.repo, key, "Approved Seerr TV request");
        if (ctx.repo.retention.get(key)?.desiredPresence === "evicted") continue;
        if (ctx.repo.tv.missingEpisodes(native.requestId).some((episode) => !previouslyAired.has(episode.id) && episode.airDate && Date.parse(episode.airDate) <= Date.now()))
          ctx.repo.admit({kind:"tv",requestId:native.requestId,reason:"initial",seasons:true});
      }
      if (covered.size !== wantedKeys.size) throw new Error("Anime projection lost requested episode identities");
      active(); ctx.repo.setJsonState(tvSeerrMappingKey(instance), tvSeerrMappingIssues(ctx.repo, instance).filter(issue => issue.requestId !== request.id));
    });
  }
  if (changed) {
    active(); const current = feedSchema.parse(ctx.repo.getJsonState(tvSeerrFeedKey(instance)));
    ctx.repo.setJsonState(tvSeerrFeedKey(instance), { baselineId: current.baselineId,
      cursor: current.cursor > changed.through ? current.cursor : changed.through });
  }
  return "done";
}
