import type { Database } from "bun:sqlite";
import { identity, settings } from "../../runtime/persistence/accounts";
import { movies, movieSeerr, movieShadow, tv as series, tvShadow } from "../../runtime/persistence/video";
import { retention, tvRetention } from "../../runtime/persistence/lifecycle";
import type { ModelProvider } from "@openai/agents-core";
import { providerStep } from "@podible/application/providers";
import type { AppSettings } from "@podible/application/settings-schema";
import { fingerprint } from "../../media/ranking";
import type { JobStore } from "../../db/job-store";
import { observedFiles } from "../../media/observed-files";
import { probeVideo } from "../../media/probe-video";
import { seerrDemand, seerrInstance } from "../../media/seerr";
import { createMovieDecider } from "../../movies/agents";
import { dualWritePayloadSchema, syncSeerrRequests } from "../../movies/dual-write";
import { approvedSeerrMovie, SeerrClient, type SeerrSource } from "../../movies/seerr";
import { evaluateMovieShadow, shadowInventory, syncMovieShadow, type MovieShadowServices } from "../../movies/shadow";
import type { ShadowObservation } from "../../movies/shadow-types";
import { RadarrObserver } from "../../movies/shadow-radarr";
import { admitTvDemand } from "../../tv/admission";
import { createTvDecider } from "../../tv/agents";
import { ANILIST_URL, ANIME_LINKS_URL, ANIME_MAPPING_URL, enrichAnimeEntry } from "../../tv/anime";
import { configuredTvCatalog } from "../../tv/catalog";
import { episodeMappingDecisionSchema } from "../../tv/episode-crosswalk";
import { createEpisodeMappingResearch } from "../../tv/episode-mapping-agent";
import { nativeTvRequestScope, verifyNativeExtension } from "../../tv/native";
import { evaluateTvShadow, projectTvShadowObservation, syncTvShadow, tvShadowInput,
  type TvShadowObservation, type TVShadowServices } from "../../tv/shadow";
import { tvShadowResultSchema, type TvShadowInput } from "../../tv/shadow-types";
import { SonarrCatalog, SonarrObserver } from "../../tv/sonarr";
import { feedSchema, legacyOriginSourceSchema, syncTvRequests, tvSeerrFeedKey, tvSeerrMappingIssues, tvSeerrMappingIssueSchema,
  tvSeerrMappingKey, tvSyncPayloadSchema, type TvSync, type TvSyncServices } from "../../tv/sync";
import { approvedSeerrTv, SeerrTvClient } from "../../tv/upstream";
import { bind, methods, provider } from "../binding";
import type { Turn } from "../turn";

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

function seerrRequests(db: Database, jobs: JobStore) {
  const users = identity(db, jobs.writeFence(db));
  const principals: Parameters<typeof seerrDemand>[0] = {
    find: (provider, principal) => users.listUsers(provider).find(u => u.provider_user_id === principal)?.id,
    registerLocal: (providerUserId, username) => users.upsertUser({ provider: "local", providerUserId, username, isAdmin: false }).id,
  };
  return (url: string, quality: AppSettings["movies"]["qualityPolicy"], backfill?: number[]) => {
    const instance = seerrInstance(url);
    return {
      instance,
      allowed: backfill && new Set(backfill),
      demand: (request: Parameters<typeof seerrDemand>[2]) => seerrDemand(principals, instance, request, quality),
    };
  };
}

// A provider response can race a settings edit. Recheck under the same
// transaction that advances the cursor or admits the request.
function syncWindow(turn: Turn<"tv_sync" | "movie_dual_write_sync">, expected: string, current: () => string, message: string) {
  function active() {
    turn.active();
    if (current() !== expected) throw new Error(message);
  }
  const commit: typeof turn.transaction = effect => turn.transaction(() => {
    active();
    return effect();
  });
  return { active, commit };
}

function movieSync(db: Database, jobs: JobStore, providers: Providers, turn: Turn<"movie_dual_write_sync">) {
  const { seerr, qualityPolicy } = providers.getSettings().movies;
  if (!seerr.url) throw new Error("Configure the Seerr request feed URL");
  const input = dualWritePayloadSchema.parse(JSON.parse(turn.job.payload_json ?? "{}"));
  const {instance, allowed, demand} = seerrRequests(db, jobs)(seerr.url, qualityPolicy, input.backfillRequestIds);
  const client = providers.seerrSource ?? new SeerrClient(seerr);
  const {active, commit} = syncWindow(turn, instance, () => seerrInstance(providers.getSettings().movies.seerr.url),
    "Seerr connection changed; start a new sync");
  const guard = jobs.writeFence(db);
  const sync = movieSeerr(db, guard), targets = movies(db, guard);
  const imported = (id: number) => !!sync.origin(instance, id);
  const project = ({ baselineId, cursor }: { baselineId: number; cursor: string }) => ({ baselineId, cursor });
  const dependencies: Parameters<typeof syncSeerrRequests>[0] = {
    feed() { active(); const feed = sync.feed(instance); return feed ? project(feed) : null; },
    latest: provider({ active }, async () => {
      const latest = await client.latest();
      return latest && { id: latest.id, createdAt: latest.createdAt };
    }),
    start: (id, cursor) => commit(() => project(sync.start(instance, id, cursor))),
    imported,
    movie: provider({ active }, id => client.movie(id)),
    admitApproved: (request, movie) => commit(() => {
      if (!approvedSeerrMovie(request) || request.media.tmdbId !== movie.tmdbId || (allowed && !allowed.has(request.id)))
        throw new Error("Not an approved movie in this sync");
      // A competing writer can import the same request during metadata I/O.
      if (imported(request.id)) return;
      const { userId, policy } = demand(request);
      const { requestId, targetId } = targets.request(userId, movie, policy, { instance, externalRequestId: request.id });
      sync.attach(instance, request, requestId);
      jobs.admit({ kind: "movie", targetId, requestId, reason: "initial" });
    }),
    ...(allowed ? { request: provider({ active }, (id: number) => {
      if (!allowed.has(id)) throw new Error("Outside requested movie backfill");
      return client.request(id);
    }) } : {
      changes: provider({ active }, (cursor: string) => client.changes(cursor)),
      advance: (cursor: string) => commit(() => { sync.advance(instance, cursor); }),
    }),
  };
  return { dependencies, input };
}

function tvSyncCommands(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  const config = settings(db, guard), tv = series(db, guard);
  return {
    requests: seerrRequests(db, jobs), ...methods(jobs, "admit"),
    ...methods(config, "getJsonState", "setJsonState"),
    tv: methods(tv, "entryByKey", "entry", "target", "requests", "requestById", "requestedEpisodes", "missingEpisodes",
      "recordSelection", "requestNativeSelection", "origins", "missingArtwork", "updateArtwork"),
    tvRetention: methods(tvRetention(db, guard), "restoreDemand"),
    retention: methods(retention(db, guard), "get", "request"),
  };
}
type TvSyncCommands = ReturnType<typeof tvSyncCommands>;

function artwork(source: TvSyncCommands, providers: Providers, turn: Turn<"tv_sync">, tv: AppSettings["tv"]): TvSync["artwork"] {
  if (!tv.sonarrUrl || !tv.sonarrApiKey) return;
  const connection = ({sonarrUrl, sonarrApiKey}: AppSettings["tv"]) => fingerprint([sonarrUrl, sonarrApiKey]);
  let catalog: TvSyncServices["catalog"];
  try { catalog = providers.tvSyncServices?.catalog ?? new SonarrCatalog({ url: tv.sonarrUrl, apiKey: tv.sonarrApiKey }); }
  catch {
    log(providers, "[tv-artwork] Sonarr artwork configuration unavailable; existing artwork retained");
    return;
  }
  if (!catalog.poster || !catalog.instance) return;
  const { instance } = catalog;
  const cursorKey = "tv-artwork-cursor:" + instance;
  const {active, commit} = syncWindow(turn, connection(tv), () => connection(providers.getSettings().tv),
    "TV artwork connection changed during refresh");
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
    commit: (id, poster) => commit(() => {
      const entry = batch.find(row => row.id === id);
      if (!entry) throw new Error("Unknown artwork refresh entry");
      if (poster) source.tv.updateArtwork(entry, poster);
      source.setJsonState(cursorKey, id);
    }),
  };
}

function nativeRefresh(source: TvSyncCommands, providers: Providers, turn: Turn<"tv_sync">, settings: AppSettings): NonNullable<TvSync["native"]> {
  const cursorKey = "tv-native-catalog-refresh-cursor";
  const config = ({ movies, tv }: AppSettings) => JSON.stringify([movies.tmdbAccessToken, tv.sonarrUrl, tv.sonarrApiKey]);
  const {active: assertCurrent, commit} = syncWindow(turn, config(settings), () => config(providers.getSettings()),
    "Native TV metadata configuration changed; start a new sync");
  const { tv } = source;
  return {
    requests: () => tv.requests().filter(r => !r.withdrawn_at && nativeTvRequestScope(r))
      .map(({ id, request_key }) => ({ id, request_key })),
    cursor: () => source.getJsonState<number>(cursorKey) ?? 0,
    resolve: provider({ active: assertCurrent }, id => configuredTvCatalog(settings).resolve(id)),
    assertCurrent,
    extend: (id, entry, selected) => commit(() => {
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
    advance: id => commit(() => { source.setJsonState(cursorKey, id); }),
  };
}

function tvBridge(source: TvSyncCommands, providers: Providers, turn: Turn<"tv_sync">,
  settings: AppSettings, backfill?: number[]): TvSync["bridge"] {
  const { tv: config, movies: { seerr, qualityPolicy } } = settings;
  const supplied = providers.tvSyncServices;
  if (!seerr.url || !seerr.apiKey || (!supplied && !(config.sonarrUrl && config.sonarrApiKey &&
    config.managedRoot && config.plexSectionId && config.plexViewPath))) return;
  const {instance, allowed, demand} = source.requests(seerr.url, qualityPolicy, backfill);
  const identity = ({ tv, movies }: AppSettings) => fingerprint([tv, movies.seerr, movies.qualityPolicy]);
  const configuration = identity(settings);
  const {active, commit} = syncWindow(turn, configuration, () => identity(providers.getSettings()),
    "TV request configuration changed; start a new sync");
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
  const issues = () => tvSeerrMappingIssues({getJsonState: source.getJsonState}, instance);
  const clear = (id: number) => { source.setJsonState(mappingKey, issues().filter(issue => issue.requestId !== id)); };
  const { tv } = source;
  return {
    feed,
    latestId: async () => (await step(() => client.latest()))?.id ?? 0,
    start: proposed => commit(() => {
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
      attempted: id => commit(() => {
        source.setJsonState(mappingKey, issues().map(item =>
          item.requestId === id ? { ...item, lastAttemptAt: new Date().toISOString() } : item));
      }),
      advance: through => commit(() => {
        const current = feedSchema.parse(source.getJsonState(feedKey));
        source.setJsonState(feedKey, { baselineId: current.baselineId, cursor: current.cursor > through ? current.cursor : through });
      }),
    },
    clear: id => commit(() => clear(id)),
    defer: issue => commit(() => {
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
        const key = fingerprint([configuration, instance, id, input]);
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
    admitApproved: (request, projection, wanted) => commit(() => {
      if (!approvedSeerrTv(request) || (allowed && !allowed.has(request.id))) throw new Error("Not an approved request in this TV sync");
      const { userId, policy } = demand(request);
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

function tvSync(source: TvSyncCommands, providers: Providers, turn: Turn<"tv_sync">) {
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

function queueAudit(jobs: JobStore, cases: Pick<ReturnType<typeof movieShadow>, "attachJob">,
  media: "movie" | "tv", {created, caseId}: {created: boolean; caseId: number}) {
  if (created) {
    const job = jobs.createJob({ type: `${media}_shadow_evaluate`, payload: {caseId},
      idempotencyKey: media + "-shadow:" + caseId, maxAttempts: 3 });
    cases.attachJob(caseId, job.id);
  }
  return created;
}

function auditCase<Row extends { jobId: number | null; input: { files: {path: string; name: string; sizeBytes: number}[] } }>(
  turn: Turn<"movie_shadow_evaluate" | "tv_shadow_evaluate">, cases: {get(id: number): Row | null},
  supplied?: Pick<MovieShadowServices, "probe">,
) {
  const movie = turn.job.type === "movie_shadow_evaluate";
  const caseId = caseIdOf(turn.job.payload_json, movie ? "movie" : "TV");
  const row = cases.get(caseId);
  if (!row || row.jobId !== turn.job.id)
    throw new Error(movie ? "Unknown shadow case execution" : "Unknown TV audit case execution");
  const files = row.input.files;
  return {
    row, caseId, jobId: turn.job.id,
    inventory: files.map(({ name, sizeBytes }) => ({ name, sizeBytes })),
    probe: provider(turn, (index: number) => {
      if (!Number.isSafeInteger(index) || !files[index]) throw new Error("Unknown audit file");
      return supplied ? supplied.probe(files[index].path) : probeVideo(files[index].path);
    }),
  };
}

export function bindings(db: Database, providers: Providers) {
  return [
    bind("movie_dual_write_sync", syncSeerrRequests, (turn, jobs) => movieSync(db, jobs, providers, turn)),
    bind("tv_sync", syncTvRequests, (turn, jobs) => tvSync(tvSyncCommands(db, jobs), providers, turn)),
    bind("movie_shadow_sync", syncMovieShadow, (turn, jobs) => {
      const cases = movieShadow(db, jobs);
      const { shadow, qualityPolicy } = providers.getSettings().movies;
      if (!shadow.enabled) throw new Error("Movie shadow mode is disabled");
      const reader = providers.movieShadowServices ?? new RadarrObserver(shadow);
      return {
        dependencies: {
          observe: provider(turn, () => reader.observe()),
          inventory: provider(turn, (observation: ShadowObservation) => shadowInventory(observation, qualityPolicy, shadow.pathMappings)),
          capture: input => turn.transaction(() => queueAudit(jobs, cases, "movie", cases.capture(input))),
        },
        input: { maxCases: shadow.maxCasesPerSync },
      };
    }),
    bind("movie_shadow_evaluate", evaluateMovieShadow, (turn, jobs) => {
      const cases = movieShadow(db, jobs);
      const settings = providers.getSettings(), { shadow } = settings.movies;
      if (!shadow.enabled) throw new Error("Movie shadow mode is disabled");
      const supplied = providers.movieShadowServices;
      const {row, jobId, caseId, probe, inventory} = auditCase(turn, cases, supplied);
      const { files, policy, observation } = row.input;
      return {
        dependencies: {
          unchanged: provider(turn, async () => {
            const current = await shadowInventory(observation, policy, shadow.pathMappings);
            return JSON.stringify(current.files) === JSON.stringify(files);
          }),
          probe,
          inspect: provider(turn, (input: Parameters<MovieShadowServices["inspect"]>[0]) => (supplied ?? createMovieDecider(settings, providers.modelProvider)).inspect(input)),
          finish: result => turn.transaction(() => {
            const current = cases.get(caseId);
            if (!current || current.jobId !== jobId || current.result) throw new Error("Movie shadow result is immutable or execution changed");
            cases.finish(caseId, result);
          }),
        },
        input: row.result ? null : {
          movie: { id: caseId, ...observation.movie }, releaseTitle: observation.releaseTitle,
          policy, files: inventory,
        },
      };
    }),
    bind("tv_shadow_sync", syncTvShadow, (turn, jobs) => {
      const cases = tvShadow(db, jobs);
      const entries = series(db, jobs.writeFence(db));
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
            const entry = prior ?? entries.upsertEntry(observation.entry);
            const input = tvShadowInput(observation, entry, inventory, settings.movies.qualityPolicy);
            return { created: queueAudit(jobs, cases, "tv", cases.capture(input)), entry };
          }),
        },
        input: { maxCases: tv.maxCasesPerSync },
      };
    }),
    bind("tv_shadow_evaluate", evaluateTvShadow, (turn, jobs) => {
      const cases = tvShadow(db, jobs);
      const settings = providers.getSettings(), supplied = providers.tvShadowServices;
      const {row, jobId, caseId, probe, inventory} = auditCase(turn, cases, supplied);
      const { files, policy, observation, entry, episodeIds } = row.input;
      const redact = tvRedaction(settings);
      return {
        dependencies: {
          unchanged: provider(turn, async () => {
            const current = await observedFiles(observation, settings.tv.pathMappings);
            return current.source === row.input.source && JSON.stringify(current.files) === JSON.stringify(files);
          }),
          probe,
          inspect: provider(turn, (input: Parameters<TVShadowServices["inspect"]>[0]) => (supplied ?? createTvDecider(settings, providers.modelProvider)).inspect(input)),
          finish: result => turn.transaction(() => {
            cases.finish(caseId, jobId, tvShadowResultSchema.parse(redact(result)));
          }),
        },
        input: row.result ? null : {
          entry, episodeIds, policy, releaseTitle: observation.releaseTitle, files: inventory,
        },
      };
    }),
  ] as const;
}
