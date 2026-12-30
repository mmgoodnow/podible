import type { Database } from "bun:sqlite";
import { identity, settings } from "../../runtime/persistence/accounts";
import { movies, movieSeerr, tv as series } from "../../runtime/persistence/video";
import { retention, tvRetention } from "../../runtime/persistence/lifecycle";
import type { ModelProvider } from "@openai/agents-core";
import { providerStep } from "@podible/application/providers";
import type { AppSettings } from "@podible/application/settings-schema";
import { fingerprint } from "@podible/lifecycle/rankings";
import type { LibraryStore } from "../../db/library-store";
import { seerrDemand, seerrInstance } from "../../media/seerr";
import { dualWritePayloadSchema, syncSeerrRequests } from "../../movies/dual-write";
import { approvedSeerrMovie, SeerrClient, type SeerrSource } from "../../movies/seerr";
import { admitTvDemand } from "../../tv/admission";
import { enrichAnimeEntry } from "../../tv/anime";
import { configuredTvCatalog } from "../../tv/catalog";
import { episodeMappingDecisionSchema } from "../../tv/episode-crosswalk";
import { createEpisodeMappingResearch } from "../../tv/episode-mapping-agent";
import { nativeTvRequestScope, verifyNativeExtension } from "../../tv/native";
import { SonarrCatalog } from "../../tv/sonarr";
import { feedSchema, syncTvRequests, tvSeerrFeedKey, tvSeerrMappingIssues, tvSeerrMappingIssueSchema,
  tvSeerrMappingKey, tvSyncPayloadSchema, type TvSync, type TvSyncServices } from "../../tv/sync";
import { approvedSeerrTv, SeerrTvClient } from "../../tv/upstream";
import { bind, methods, provider } from "../binding";
import type { Turn } from "../turn";

type Providers = {
  getSettings(): AppSettings;
  onLog?(message: string): void;
  modelProvider?: ModelProvider;
  tvSyncServices?: TvSyncServices;
  seerrSource?: SeerrSource;
};

function log(providers: Providers, message: string) {
  if (providers.onLog) providers.onLog(message);
  else console.log(message);
}

function seerrRequests(db: Database, repository: LibraryStore) {
  const users = identity(db, repository.writeFence(db));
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

function movieSync(db: Database, repository: LibraryStore, providers: Providers, turn: Turn<"movie_dual_write_sync">) {
  const { seerr, qualityPolicy } = providers.getSettings().movies;
  if (!seerr.url) throw new Error("Configure the Seerr request feed URL");
  const input = dualWritePayloadSchema.parse(JSON.parse(turn.input_json ?? "{}"));
  const {instance, allowed, demand} = seerrRequests(db, repository)(seerr.url, qualityPolicy, input.backfillRequestIds);
  const client = providers.seerrSource ?? new SeerrClient(seerr);
  const {active, commit} = syncWindow(turn, instance, () => seerrInstance(providers.getSettings().movies.seerr.url),
    "Seerr connection changed; start a new sync");
  const guard = repository.writeFence(db);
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
      repository.admit({ kind: "movie", targetId, requestId, reason: "initial" });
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

function tvSyncCommands(db: Database, repository: LibraryStore) {
  const guard = repository.writeFence(db);
  const config = settings(db, guard), tv = series(db, guard);
  return {
    requests: seerrRequests(db, repository), ...methods(repository, "admit"),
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
    request: allowed ? id => step(() => {
      if (!allowed.has(id)) throw new Error("Outside requested TV backfill");
      return client.request(id);
    }) : undefined,
    incremental: allowed ? undefined : {
      changes: since => step(() => client.changes(since)),
      imported: id => tv.origins(instance, id).length > 0,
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
  const input = tvSyncPayloadSchema.parse(JSON.parse(turn.input_json ?? "{}"));
  const settings = providers.getSettings();
  const dependencies: TvSync = { log: message => log(providers, message) };
  if (!input.backfillRequestIds) {
    dependencies.artwork = artwork(source, providers, turn, settings.tv);
    dependencies.native = nativeRefresh(source, providers, turn, settings);
  }
  dependencies.bridge = tvBridge(source, providers, turn, settings, input.backfillRequestIds);
  return { dependencies, input };
}

export function bindings(db: Database, providers: Providers) {
  return [
    bind("movie_dual_write_sync", syncSeerrRequests, (turn, repository) => movieSync(db, repository, providers, turn)),
    bind("tv_sync", syncTvRequests, (turn, repository) => tvSync(tvSyncCommands(db, repository), providers, turn)),
  ] as const;
}
