import type { ModelProvider } from "@openai/agents-core";
import { providerStep } from "@podible/application/providers";
import type { AppSettings } from "@podible/application/settings-schema";
import { createHash } from "node:crypto";
import type { IdentityStore } from "../../db/identity-store";
import type { JobStore } from "../../db/job-store";
import type { SettingsStore } from "../../db/settings-store";
import { observedFiles } from "../../media/observed-files";
import { probeVideo } from "../../media/probe-video";
import type { RetentionRepo } from "../../media/retention-repo";
import { seerrDemand, seerrInstance } from "../../media/seerr";
import type { TvRetentionRepo } from "../../media/tv-retention-repo";
import { createMovieDecider } from "../../movies/agents";
import { dualWritePayloadSchema, syncSeerrRequests } from "../../movies/dual-write";
import type { MovieRepo } from "../../movies/repo";
import { approvedSeerrMovie, SeerrClient, type SeerrSource } from "../../movies/seerr";
import type { MovieSeerrRepo } from "../../movies/seerr-repo";
import { evaluateMovieShadow, shadowInventory, syncMovieShadow, type MovieShadowServices } from "../../movies/shadow";
import type { ShadowObservation } from "../../movies/shadow-types";
import { RadarrObserver } from "../../movies/shadow-radarr";
import type { MovieShadowRepo } from "../../movies/shadow-repo";
import { admitTvDemand } from "../../tv/admission";
import { createTvDecider } from "../../tv/agents";
import { ANILIST_URL, ANIME_LINKS_URL, ANIME_MAPPING_URL, enrichAnimeEntry } from "../../tv/anime";
import { configuredTvCatalog } from "../../tv/catalog";
import { episodeMappingDecisionSchema } from "../../tv/episode-crosswalk";
import { createEpisodeMappingResearch } from "../../tv/episode-mapping-agent";
import { nativeTvRequestScope, verifyNativeExtension } from "../../tv/native";
import type { TvRepo } from "../../tv/repo";
import { evaluateTvShadow, projectTvShadowObservation, syncTvShadow, tvShadowInput,
  type TvShadowObservation, type TVShadowServices } from "../../tv/shadow";
import type { TvShadowRepo } from "../../tv/shadow-repo";
import { tvShadowResultSchema, type TvShadowInput } from "../../tv/shadow-types";
import { SonarrCatalog, SonarrObserver } from "../../tv/sonarr";
import { feedSchema, legacyOriginSourceSchema, syncTvRequests, tvSeerrFeedKey, tvSeerrMappingIssueSchema,
  tvSeerrMappingKey, tvSyncPayloadSchema, type TvSync, type TvSyncServices } from "../../tv/sync";
import { approvedSeerrTv, SeerrTvClient } from "../../tv/upstream";
import { bind, methods, provider, type Turn } from "../binding";

type Sources = Pick<JobStore, "admit" | "createJob"> & Pick<SettingsStore, "getJsonState" | "setJsonState"> & {
  identity: Pick<IdentityStore, "listUsers" | "upsertUser">;
  movies: Pick<MovieRepo, "request">;
  movieSeerr: Pick<MovieSeerrRepo, "feed" | "start" | "advance" | "origin" | "attach">;
  movieShadow: Pick<MovieShadowRepo, "capture" | "attachJob" | "get" | "finish">;
  tvShadow: Pick<TvShadowRepo, "capture" | "attachJob" | "get" | "finish">;
  tv: Pick<TvRepo, "upsertEntry" | "entryByKey" | "entry" | "target" | "requests" | "requestById" | "requestedEpisodes"
    | "missingEpisodes" | "recordSelection" | "requestNativeSelection" | "origins" | "missingArtwork" | "updateArtwork">;
  tvRetention: Pick<TvRetentionRepo, "restoreDemand">;
  retention: Pick<RetentionRepo, "get" | "request">;
};
type Providers = {
  getSettings(): AppSettings;
  onLog?(message: string): void;
  modelProvider?: ModelProvider;
  movieShadowServices?: MovieShadowServices;
  tvShadowServices?: TVShadowServices;
  tvSyncServices?: TvSyncServices;
  seerrSource?: SeerrSource;
};

function log(providers: Providers, message: string) {
  if (providers.onLog) providers.onLog(message);
  else console.log(message);
}

function requester(identity: Sources["identity"]): Parameters<typeof seerrDemand>[0] {
  return {
    find: (provider, principal) => identity.listUsers(provider).find(u => u.provider_user_id === principal)?.id,
    registerLocal: (providerUserId, username) => identity.upsertUser({ provider: "local", providerUserId, username, isAdmin: false }).id,
  };
}

function movieSync(source: Sources, providers: Providers, turn: Turn<"movie_dual_write_sync">) {
  const { seerr, qualityPolicy } = providers.getSettings().movies;
  if (!seerr.url) throw new Error("Configure the Seerr request feed URL");
  const input = dualWritePayloadSchema.parse(JSON.parse(turn.job.payload_json ?? "{}"));
  const instance = seerrInstance(seerr.url);
  const client = providers.seerrSource ?? new SeerrClient(seerr);
  const active = () => {
    turn.active();
    if (instance !== seerrInstance(providers.getSettings().movies.seerr.url))
      throw new Error("Seerr connection changed; start a new sync");
  };
  const sync = source.movieSeerr;
  const imported = (id: number) => !!sync.origin(instance, id);
  const project = ({ baselineId, cursor }: { baselineId: number; cursor: string }) => ({ baselineId, cursor });
  const ids = input.backfillRequestIds && new Set(input.backfillRequestIds);
  const dependencies: Parameters<typeof syncSeerrRequests>[0] = {
    feed() { active(); const feed = sync.feed(instance); return feed ? project(feed) : null; },
    latest: provider({ active }, async () => {
      const latest = await client.latest();
      return latest && { id: latest.id, createdAt: latest.createdAt };
    }),
    start: (id, cursor) => turn.transaction(() => { active(); return project(sync.start(instance, id, cursor)); }),
    imported,
    movie: provider({ active }, id => client.movie(id)),
    admitApproved: (request, movie) => turn.transaction(() => {
      active();
      if (!approvedSeerrMovie(request) || request.media.tmdbId !== movie.tmdbId || (ids && !ids.has(request.id)))
        throw new Error("Not an approved movie in this sync");
      // A competing writer can import the same request during metadata I/O.
      if (imported(request.id)) return;
      const { userId, policy } = seerrDemand(requester(source.identity), instance, request, qualityPolicy);
      const { requestId, targetId } = source.movies.request(userId, movie, policy, { instance, externalRequestId: request.id });
      sync.attach(instance, request, requestId);
      source.admit({ kind: "movie", targetId, requestId, reason: "initial" });
    }),
    ...(ids ? { request: provider({ active }, (id: number) => {
      if (!ids.has(id)) throw new Error("Outside requested movie backfill");
      return client.request(id);
    }) } : {
      changes: provider({ active }, (cursor: string) => client.changes(cursor)),
      advance: (cursor: string) => turn.transaction(() => { active(); sync.advance(instance, cursor); }),
    }),
  };
  return { dependencies, input };
}

function artwork(source: Sources, providers: Providers, turn: Turn<"tv_sync">, tv: AppSettings["tv"]): TvSync["artwork"] {
  if (!tv.sonarrUrl || !tv.sonarrApiKey) return;
  const { sonarrUrl, sonarrApiKey } = tv;
  let catalog: TvSyncServices["catalog"];
  try { catalog = providers.tvSyncServices?.catalog ?? new SonarrCatalog({ url: tv.sonarrUrl, apiKey: tv.sonarrApiKey }); }
  catch {
    log(providers, "[tv-artwork] Sonarr artwork configuration unavailable; existing artwork retained");
    return;
  }
  if (!catalog.poster || !catalog.instance) return;
  const { instance } = catalog;
  const cursorKey = "tv-artwork-cursor:" + instance;
  const active = () => {
    turn.active();
    const now = providers.getSettings().tv;
    if (now.sonarrUrl !== sonarrUrl || now.sonarrApiKey !== sonarrApiKey)
      throw new Error("TV artwork connection changed during refresh");
  };
  const batch = source.tv.missingArtwork(source.getJsonState<number>(cursorKey) ?? 0, 3);
  return {
    missing: () => batch.map(({ id, refs, tvdbId, tmdbId }) => {
      const matches = refs.filter(ref => ref.provider === "sonarr" && ref.instance === instance && /^[1-9]\d*$/.test(ref.id));
      return { id, tvdbId, tmdbId, seriesId: matches.length === 1 ? Number(matches[0]!.id) : null };
    }),
    poster: provider({ active }, ref => catalog.poster!(ref)),
    unavailable(id) {
      active();
      log(providers, `[tv-artwork] metadata unavailable for entry=${id}; existing artwork retained`);
    },
    commit: (id, poster) => turn.transaction(() => {
      active();
      const entry = batch.find(row => row.id === id);
      if (!entry) throw new Error("Unknown artwork refresh entry");
      if (poster) source.tv.updateArtwork(entry, poster);
      source.setJsonState(cursorKey, id);
    }),
  };
}

function nativeRefresh(source: Sources, providers: Providers, turn: Turn<"tv_sync">, settings: AppSettings): NonNullable<TvSync["native"]> {
  const cursorKey = "tv-native-catalog-refresh-cursor";
  const config = ({ movies, tv }: AppSettings) => JSON.stringify([movies.tmdbAccessToken, tv.sonarrUrl, tv.sonarrApiKey]);
  const expected = config(settings);
  const assertCurrent = () => {
    turn.active();
    if (config(providers.getSettings()) !== expected)
      throw new Error("Native TV metadata configuration changed; start a new sync");
  };
  const { tv } = source;
  return {
    requests: () => tv.requests().filter(r => !r.withdrawn_at && nativeTvRequestScope(r))
      .map(({ id, request_key }) => ({ id, request_key })),
    cursor: () => source.getJsonState<number>(cursorKey) ?? 0,
    resolve: provider({ active: assertCurrent }, id => configuredTvCatalog(settings).resolve(id)),
    assertCurrent,
    extend: (id, entry, selected) => turn.transaction(() => {
      assertCurrent();
      const current = tv.requestById(id);
      const scope = current && !current.withdrawn_at && nativeTvRequestScope(current);
      if (!scope || !current) return false;
      const target = tv.target(current.target_id)!;
      verifyNativeExtension(tv.entry(target.entry_id)!, tv.requestedEpisodes(id), entry, selected);
      // Keep the original claim's policy even after administrator edits.
      tv.requestNativeSelection(current.user_id, entry, JSON.parse(target.policy_json), scope.seasonNumbers,
        scope.specialEpisodeKeys ?? [], [...selected]);
      return true;
    }),
    advance: id => turn.transaction(() => { assertCurrent(); source.setJsonState(cursorKey, id); }),
  };
}

function tvBridge(source: Sources, providers: Providers, turn: Turn<"tv_sync">,
  settings: AppSettings, backfill?: number[]): TvSync["bridge"] {
  const { tv: config, movies: { seerr, qualityPolicy } } = settings;
  const supplied = providers.tvSyncServices;
  if (!seerr.url || !seerr.apiKey || (!supplied && !(config.sonarrUrl && config.sonarrApiKey &&
    config.managedRoot && config.plexSectionId && config.plexViewPath))) return;
  const allowed = backfill && new Set(backfill);
  const instance = seerrInstance(seerr.url);
  const fingerprint = ({ tv, movies }: AppSettings) => createHash("sha256")
    .update(JSON.stringify([tv, movies.seerr, movies.qualityPolicy])).digest("hex");
  const configuration = fingerprint(settings);
  const active = () => {
    turn.active();
    if (configuration !== fingerprint(providers.getSettings()))
      throw new Error("TV request configuration changed; start a new sync");
  };
  const step = <T>(read: () => Promise<T>) =>
    providerStep({ assertOperationActive: active, deferProvider: ms => turn.deferProvider(ms) }, read);
  const client = supplied?.source ?? new SeerrTvClient(seerr);
  const catalog = supplied?.catalog ?? new SonarrCatalog({ url: config.sonarrUrl, apiKey: config.sonarrApiKey });
  const fallback = supplied ? supplied.fallbackCatalog : settings.movies.tmdbAccessToken ? configuredTvCatalog(settings) : undefined;
  const feedKey = tvSeerrFeedKey(instance), mappingKey = tvSeerrMappingKey(instance);
  const feed = () => {
    const saved = source.getJsonState(feedKey);
    return saved == null ? null : feedSchema.parse(saved);
  };
  const issues = () => tvSeerrMappingIssueSchema.array().parse(source.getJsonState(mappingKey) ?? []);
  const clear = (id: number) => { source.setJsonState(mappingKey, issues().filter(issue => issue.requestId !== id)); };
  const { tv } = source;
  return {
    feed,
    latestId: async () => (await step(() => client.latest()))?.id ?? 0,
    start: proposed => turn.transaction(() => {
      active();
      const current = feed();
      if (current) return current;
      const initial = feedSchema.parse(proposed);
      source.setJsonState(feedKey, initial);
      return initial;
    }),
    request: id => step(() => {
      if (allowed && !allowed.has(id)) throw new Error("Outside requested TV backfill");
      return client.request(id);
    }),
    incremental: allowed ? undefined : {
      changes: since => step(() => client.changes(since)),
      imported: id => tv.origins(instance, id).length > 0,
      legacyIds: () => [...new Set(tv.origins(instance).filter(origin => legacyOriginSourceSchema.safeParse(origin.source).success)
        .map(origin => origin.externalRequestId))].sort((a, b) => a - b),
      pending: () => issues().map(({ requestId, lastAttemptAt }) => ({ requestId, lastAttemptAt })),
      retry: provider({ active }, id => client.request(id)),
      attempted: id => turn.transaction(() => {
        active();
        source.setJsonState(mappingKey, issues().map(item =>
          item.requestId === id ? { ...item, lastAttemptAt: new Date().toISOString() } : item));
      }),
      advance: through => turn.transaction(() => {
        active();
        const current = feedSchema.parse(source.getJsonState(feedKey));
        source.setJsonState(feedKey, { baselineId: current.baselineId, cursor: current.cursor > through ? current.cursor : through });
      }),
    },
    clear: id => turn.transaction(() => { active(); clear(id); }),
    defer: issue => turn.transaction(() => {
      active();
      const previous = issues(), now = new Date().toISOString();
      const firstSeenAt = previous.find(item => item.requestId === issue.requestId)?.firstSeenAt ?? now;
      const pending = tvSeerrMappingIssueSchema.parse({ ...issue, firstSeenAt, lastAttemptAt: now });
      source.setJsonState(mappingKey, [...previous.filter(item => item.requestId !== issue.requestId), pending]);
    }),
    resolveSeerr: request => step(() => catalog.resolveSeerr(request)),
    fallback: fallback && (id => step(() => fallback.resolve(id))),
    mapping: client.season && {
      season: (id, season) => step(() => client.season!(id, season)),
      previous: (key, requestId) => [...new Map([...(tv.entryByKey(key)?.episodes ?? []), ...tv.origins(instance, requestId)
        .flatMap(origin => tv.entry(origin.entryId)?.episodes ?? [])].map(ep => [ep.key, ep])).values()],
      research: provider({ active }, async (id, input) => {
        const key = createHash("sha256").update(JSON.stringify([configuration, instance, id, input])).digest("hex");
        const saved = turn.syncReceipts.research(key);
        if (saved !== undefined) return episodeMappingDecisionSchema.array().parse(saved);
        const decisions = supplied?.researchEpisodes
          ? await supplied.researchEpisodes(input) : await createEpisodeMappingResearch(settings, providers.modelProvider)(input);
        active();
        log(providers, `[tv-episode-mapping] request=${id} researched ${decisions.length} episodes; ${decisions.filter(d => d.targetKey === null).length} unresolved`);
        turn.syncReceipts.recordResearch(key, episodeMappingDecisionSchema.array().parse(decisions));
        return decisions;
      }),
    },
    priorEpisodes: id => tv.origins(instance, id).flatMap(origin => tv.requestedEpisodes(origin.requestId).map(ep => ({ key: ep.key }))),
    enrich: provider({ active }, entry => supplied ? supplied.enrich(entry) : enrichAnimeEntry(entry)),
    admitApproved: (request, projection, wanted) => turn.transaction(() => {
      active();
      if (!approvedSeerrTv(request) || (allowed && !allowed.has(request.id))) throw new Error("Not an approved request in this TV sync");
      const { userId, policy } = seerrDemand(requester(source.identity), instance, request, qualityPolicy);
      const target = (id: number) => ({ namespace: "tv-target", id: String(id) });
      admitTvDemand({
        source: "seerr", is4k: request.is4k, entries: projection.entries, wanted, policy, backfill: !!allowed,
        prior: () => tv.origins(instance, request.id).map(({ entryId, requestId, source }) => ({
          key: tv.entry(entryId)!.key, requestId, source, episodes: tv.requestedEpisodes(requestId),
          policy: JSON.parse(tv.target(tv.requestById(requestId)!.target_id)!.policy_json),
        })),
        record: selection => tv.recordSelection({ ...selection, userId, origin: {
          instance, externalRequestId: request.id, source: { request, warnings: projection.warnings },
        } }),
        withdrawn: id => !!tv.requestById(id)!.withdrawn_at,
        presence: id => source.retention.get(target(id))?.desiredPresence,
        restore: (id, episodes) => { source.tvRetention.restoreDemand(id, episodes); },
        ensurePresent: id => { source.retention.request(target(id), { expectedRevision: 0, reason: "Approved Seerr TV request" }); },
        missing: id => tv.missingEpisodes(id),
        admitInitial: requestId => { source.admit({ kind: "tv", requestId, reason: "initial", seasons: true }); },
        clearMappingIssue: () => { active(); clear(request.id); },
      });
    }),
  };
}

function tvSync(source: Sources, providers: Providers, turn: Turn<"tv_sync">) {
  const input = tvSyncPayloadSchema.parse(JSON.parse(turn.job.payload_json ?? "{}"));
  const settings = providers.getSettings();
  const dependencies: TvSync = { log: message => log(providers, message) };
  if (!input.backfillRequestIds) {
    dependencies.artwork = artwork(source, providers, turn, settings.tv);
    dependencies.native = nativeRefresh(source, providers, turn, settings);
  }
  dependencies.bridge = tvBridge(source, providers, turn, settings, input.backfillRequestIds);
  return { dependencies, input };
}

/** Keep redaction secrets on the provider side of both TV audit operations. */
function tvRedaction(settings: AppSettings) {
  const secrets = [settings.agents.apiKey, settings.tv.sonarrApiKey, settings.movies.seerr.apiKey,
    settings.movies.plexToken, settings.movies.tmdbAccessToken, settings.prowlarr.apiKey].filter(Boolean);
  const visit = (item: unknown): unknown => {
    if (typeof item === "string") {
      let value = item;
      for (const secret of secrets) value = value.replaceAll(secret, "[redacted]");
      return value.replace(/https?:\/\/[^\s<>"']+/gi, url =>
        [ANIME_MAPPING_URL, ANIME_LINKS_URL, ANILIST_URL].includes(url.split("#")[0]!) ? url : "[redacted URL]")
        .replace(/\b(api[-_]?key|passkey|token|authorization)\s*[:=]\s*[^\s,;]+/gi, "$1=[redacted]");
    }
    if (Array.isArray(item)) return item.map(visit);
    if (item && typeof item === "object") return Object.fromEntries(Object.entries(item).map(([key, entry]) => [key, visit(entry)]));
    return item;
  };
  return <T>(value: T): T => visit(value) as T;
}

function caseIdOf(payload: string | null, name: string) {
  let id: number;
  try { id = JSON.parse(payload ?? "{}").caseId; }
  catch { throw new Error("Invalid " + name + " audit execution payload"); }
  if (!Number.isSafeInteger(id) || id < 1) throw new Error("Invalid " + name + " audit case identity");
  return id;
}

function probeAt(files: { path: string }[], index: number, probe: typeof probeVideo) {
  if (!Number.isSafeInteger(index) || !files[index]) throw new Error("Unknown audit file");
  const { path } = files[index];
  return probe(path);
}

export function bindings(source: Sources, providers: Providers) {
  return [
    bind("movie_dual_write_sync", syncSeerrRequests, turn => movieSync(source, providers, turn)),
    bind("tv_sync", syncTvRequests, turn => tvSync(source, providers, turn)),
    bind("movie_shadow_sync", syncMovieShadow, turn => {
      const { shadow, qualityPolicy } = providers.getSettings().movies;
      if (!shadow.enabled) throw new Error("Movie shadow mode is disabled");
      const reader = providers.movieShadowServices ?? new RadarrObserver(shadow);
      return {
        dependencies: {
          observe: provider(turn, () => reader.observe()),
          inventory: provider(turn, (observation: ShadowObservation) => shadowInventory(observation, qualityPolicy, shadow.pathMappings)),
          capture: input => turn.transaction(() => {
            const { created, caseId } = source.movieShadow.capture(input);
            if (created) {
              const job = source.createJob({ type: "movie_shadow_evaluate", payload: { caseId },
                idempotencyKey: "movie-shadow:" + caseId, maxAttempts: 3 });
              source.movieShadow.attachJob(caseId, job.id);
            }
            return created;
          }),
        },
        input: { maxCases: shadow.maxCasesPerSync },
      };
    }),
    bind("movie_shadow_evaluate", evaluateMovieShadow, turn => {
      const settings = providers.getSettings(), { shadow } = settings.movies;
      if (!shadow.enabled) throw new Error("Movie shadow mode is disabled");
      const jobId = turn.job.id, caseId = caseIdOf(turn.job.payload_json, "movie");
      const row = source.movieShadow.get(caseId);
      if (!row || row.jobId !== jobId) throw new Error("Unknown shadow case execution");
      const { files, policy, observation } = row.input;
      const supplied = providers.movieShadowServices;
      const probe = supplied ? methods(supplied, "probe").probe : probeVideo;
      return {
        dependencies: {
          unchanged: provider(turn, async () => {
            const current = await shadowInventory(observation, policy, shadow.pathMappings);
            return JSON.stringify(current.files) === JSON.stringify(files);
          }),
          probe: provider(turn, (index: number) => probeAt(files, index, probe)),
          inspect: provider(turn, (input: Parameters<MovieShadowServices["inspect"]>[0]) => (supplied ?? createMovieDecider(settings, providers.modelProvider)).inspect(input)),
          finish: result => turn.transaction(() => {
            const current = source.movieShadow.get(caseId);
            if (!current || current.jobId !== jobId || current.result) throw new Error("Movie shadow result is immutable or execution changed");
            source.movieShadow.finish(caseId, result);
          }),
        },
        input: row.result ? null : {
          movie: { id: caseId, ...observation.movie }, releaseTitle: observation.releaseTitle,
          policy, files: files.map(({ name, sizeBytes }) => ({ name, sizeBytes })),
        },
      };
    }),
    bind("tv_shadow_sync", syncTvShadow, turn => {
      const settings = providers.getSettings(), { tv } = settings;
      if (!tv.sonarrUrl.trim() || !tv.sonarrApiKey.trim()) throw new Error("Configure the server Sonarr connection for TV observation");
      const supplied = providers.tvShadowServices, redact = tvRedaction(settings);
      return {
        dependencies: {
          observe: provider(turn, async () => {
            if (supplied) return redact(await supplied.observe());
            const reader = new SonarrObserver({ url: tv.sonarrUrl, apiKey: tv.sonarrApiKey, lookbackDays: tv.lookbackDays });
            const observations: TvShadowObservation[] = [];
            for (const raw of await reader.observe()) {
              turn.active();
              observations.push(...await projectTvShadowObservation(raw));
            }
            return redact(observations);
          }),
          inventory: provider(turn, (observation: TvShadowInput["observation"]) => observedFiles(observation, tv.pathMappings)),
          capture: (observation, inventory, prior) => turn.transaction(() => {
            const entry = prior ?? source.tv.upsertEntry(observation.entry);
            const input = tvShadowInput(observation, entry, inventory, settings.movies.qualityPolicy);
            const { caseId, created } = source.tvShadow.capture(input);
            if (created) {
              const job = source.createJob({ type: "tv_shadow_evaluate", payload: { caseId },
                idempotencyKey: "tv-shadow:" + caseId, maxAttempts: 3 });
              source.tvShadow.attachJob(caseId, job.id);
            }
            return { created, entry };
          }),
        },
        input: { maxCases: tv.maxCasesPerSync },
      };
    }),
    bind("tv_shadow_evaluate", evaluateTvShadow, turn => {
      const jobId = turn.job.id, caseId = caseIdOf(turn.job.payload_json, "TV");
      const row = source.tvShadow.get(caseId);
      if (!row || row.jobId !== jobId) throw new Error("Unknown TV audit case execution");
      const settings = providers.getSettings(), supplied = providers.tvShadowServices;
      const probe = supplied ? methods(supplied, "probe").probe : probeVideo;
      const { files, policy, observation, entry, episodeIds } = row.input;
      const redact = tvRedaction(settings);
      return {
        dependencies: {
          unchanged: provider(turn, async () => {
            const current = await observedFiles(observation, settings.tv.pathMappings);
            return current.source === row.input.source && JSON.stringify(current.files) === JSON.stringify(files);
          }),
          probe: provider(turn, (index: number) => probeAt(files, index, probe)),
          inspect: provider(turn, (input: Parameters<TVShadowServices["inspect"]>[0]) => (supplied ?? createTvDecider(settings, providers.modelProvider)).inspect(input)),
          finish: result => turn.transaction(() => {
            source.tvShadow.finish(caseId, jobId, tvShadowResultSchema.parse(redact(result)));
          }),
        },
        input: row.result ? null : {
          entry, episodeIds, policy, releaseTitle: observation.releaseTitle, files: files.map(({ name, sizeBytes }) => ({ name, sizeBytes })),
        },
      };
    }),
  ] as const;
}
