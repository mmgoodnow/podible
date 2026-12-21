import { forStateRead } from "../fixtures/inputs";
import { expect, spyOn, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { seerrInstance } from "../../src/media/seerr";
import { testStores } from "../fixtures/stores";
import { tvSeerrFeedKey, tvSeerrMappingIssues, tvSeerrMappingKey, tvSyncPayloadSchema, type TvSyncServices } from "../../src/tv/sync";
import { SonarrCatalog } from "../../src/tv/sonarr";
import { TvRepo } from "../../src/tv/repo";
import { sonarrInstance, TvUpstreamError } from "../../src/tv/upstream";
import type { TvCatalogEntry } from "../../src/tv/types";
import type { SeerrTvRequest } from "../../src/tv/upstream";
import { dispatchSync } from "../fixtures/sync-worker";
import { testWorker } from "../fixtures/native-worker";

function sourceRequest(id: number, overrides: Partial<SeerrTvRequest> = {}): SeerrTvRequest {
  return {
    id, type: "tv", status: 2, is4k: false,
    createdAt: new Date(Date.now() + id * 1000).toISOString(), updatedAt: new Date(Date.now() + id * 1000).toISOString(),
    media: { tmdbId: 101, tvdbId: 307375 }, requestedBy: { id: 42, plexId: 999, displayName: "Viewer" },
    seasons: [{ seasonNumber: 1, status: 2 }], ...overrides,
  };
}
function catalog(futureOnly = false): TvCatalogEntry {
  return {
    key: "tvdb:307375", tvdbId: 307375, tmdbId: 101, title: "Anime Provider Aggregate", aliases: [], year: 2016,
    anime: true, source: "sonarr:fixture:series:1", relations: [],
    episodes: [101, 102, 201, 202, 301].map((id) => ({
      key: `tvdb:${id}`, title: "Episode", airDate: futureOnly || id === 202 ? "2099-01-01" : "2016-01-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: Math.floor(id / 100), episode: id % 100, absolute: id % 100 + (Math.floor(id / 100) - 1) * 12,
        source: "tvdb:307375:aired" }],
    })),
  };
}

function beforeSecondEpisode(futureOnly = false) {
  const entry = catalog(futureOnly);
  entry.episodes = entry.episodes.filter(ep => ep.key !== "tvdb:102");
  return entry;
}

async function setup() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-sync-")));
  const appPath = path.join(root, "app.sqlite");
  let db = openDatabase(appPath);
  let repo = testStores(db);

  const settings = repo.settings.ensureSettings();
  settings.agents.apiKey = "";
  settings.movies.seerr = { url: "https://seerr.invalid/base", apiKey: "seerr-fixture-private", pollIntervalMinutes: 1 };
  settings.movies.plexUrl = "http://plex.invalid";
  settings.movies.plexToken = "plex-fixture-private";
  settings.tv = { ...settings.tv, sonarrUrl: "https://sonarr.invalid/base", sonarrApiKey: "sonarr-fixture-private",
    managedRoot: root, plexSectionId: "9", plexViewPath: "/data/views/plex/tv" };
  repo.settings.updateSettings(settings);
  const records = new Map([[100, sourceRequest(100)]]);
  let rawCatalog = catalog();
  const calls = { latest: 0, changes: [] as string[], requests: [] as number[], catalogs: [] as number[], enrich: 0 };
  const services: TvSyncServices = {
    source: {
      latest: async () => { calls.latest++; return structuredClone([...records.values()].sort((a, b) => b.id - a.id)[0] ?? null); },
      changes: async (since) => {
        calls.changes.push(since);
        // Deliberately return overlap, including already consumed request IDs.
        const requests = structuredClone([...records.values()]);
        return { requests, through: new Date(Math.max(Date.parse(since), ...requests.map((request) => Date.parse(request.updatedAt)))).toISOString() };
      },
      request: async (id) => { calls.requests.push(id); const request = records.get(id); if (!request) throw new Error("Unknown fixture request"); return structuredClone(request); },
    },
    catalog: { resolveSeerr: async (request) => { calls.catalogs.push(request.id); return structuredClone(rawCatalog); } },
    enrich: async (input) => {
      calls.enrich++;
      const entries = [1, 2, 3].map((season) => ({ ...input, key: `anidb:${1000 + season}`, title: "Same anime title",
        episodes: input.episodes.filter((ep) => ep.numbering.some((n) => n.scheme === "tvdb:aired" && n.season === season)),
        relations: season === 1 ? [{ key: "anidb:1002", title: "Same anime title", relation: "SEQUEL", source: "anilist:exact-ID:fixture" }] : [],
      })).filter((entry) => entry.episodes.length);
      return { entries, warnings: [], unmappedEpisodeKeys: [] };
    },
  };
  const context = { get db() { return repo.db; }, getSettings: () => repo.settings.ensureSettings(), onLog() {}, tvSyncServices: services };
  const instance = seerrInstance(settings.movies.seerr.url), feedKey = tvSeerrFeedKey(instance);
  const sync = async (payload: Record<string, unknown> = {}) => {
    const job = repo.jobs.createJob({ type: "tv_sync", payload, maxAttempts: 1 });
    await dispatchSync(db, context, job.id);
    return job;
  };
  const nativeOutbox = () => db.query(`SELECT c.job_id FROM job_executions c JOIN jobs j ON j.id=c.job_id
    WHERE j.type='tv_acquire' ORDER BY c.job_id`).all();
  const count = (table: string) => (db.query(`SELECT COUNT(*) AS n FROM ${table}`).get() as { n: number }).n;
  return {
    root, records, calls, services, context, instance, feedKey, sync, count, nativeOutbox,
    setCatalog: (next: TvCatalogEntry) => { rawCatalog = structuredClone(next); },
    get repo() { return repo; }, get db() { return db; },
    reopen: () => { db.close(); db = openDatabase(appPath); repo = testStores(db); },
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); },
  };
}

test("one missing Sonarr series does not block the cursor; only an exact catalog match recovers after restart", async () => {
  const s = await setup();
  try {
    await s.sync();
    s.records.set(101, sourceRequest(101));
    s.records.set(102, sourceRequest(102));
    const empty = new SonarrCatalog({ url: "https://sonarr.invalid", apiKey: "fixture" }, async () => Response.json([]));
    s.services.catalog.resolveSeerr = async request => request.id === 101 ? empty.resolveSeerr(request) : catalog(true);
    s.services.fallbackCatalog = { resolve: async () => ({ ...catalog(true), tvdbId: 42 }) };
    await s.sync();
    expect(s.repo.tv.origins(s.instance, 101)).toHaveLength(0);
    expect(s.repo.tv.origins(s.instance, 102)).not.toHaveLength(0);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance).map(issue => issue.requestId)).toEqual([101]);
    expect(s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey)!.cursor).toBe(s.records.get(102)!.updatedAt);
    s.reopen();
    s.services.source.changes = async since => ({ requests: [], through: since });
    s.services.fallbackCatalog = { resolve: async () => catalog(true) };
    await s.sync();
    expect(s.calls.requests).toContain(101);
    expect(s.repo.tv.origins(s.instance, 101)).not.toHaveLength(0);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)).toEqual([]);
    expect(s.nativeOutbox()).toEqual([]);
  } finally { await s.close(); }
});

test("Sonarr authentication failures are not missing titles", async () => {
  const s = await setup();
  try {
    await s.sync();
    const before = s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey);
    s.records.set(101, sourceRequest(101));
    s.services.catalog.resolveSeerr = async () => { throw new TvUpstreamError("sonarr", "unauthorized", 401); };
    s.services.fallbackCatalog = { resolve: async () => { throw new Error("unexpected fallback"); } };
    await expect(s.sync()).rejects.toThrow("unauthorized");
    expect(s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey)).toEqual(before);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)).toEqual([]);
  } finally { await s.close(); }
});

test("TV sync activation never backfills history and future-only approved season intent is retained without acquisition", async () => {
  const s = await setup();
  try {
    await s.sync();
    const activated = s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)!;
    expect(activated.baselineId).toBe(100);
    expect(s.repo.tv.requests()).toEqual([]);
    expect(s.calls.catalogs).toEqual([]);
    s.records.set(101, sourceRequest(101, { status: 1 }));
    await s.sync();
    expect(s.repo.tv.requests()).toEqual([]);
    s.setCatalog(catalog(true));
    s.records.set(101, sourceRequest(101, { seasons: [{ seasonNumber: 2, status: 2 }, { seasonNumber: 3, status: 1 }] }));
    await s.sync();
    await s.sync();
    const origins = s.repo.tv.origins(s.instance, 101);
    expect(origins).toHaveLength(1);
    expect(s.repo.tv.entry(origins[0]!.entryId)!.key).toBe("anidb:1002");
    expect(s.repo.tv.requestedEpisodes(origins[0]!.requestId).map((ep) => ep.key)).toEqual(["tvdb:201", "tvdb:202"]);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
    expect(s.nativeOutbox()).toEqual([]);
    expect(s.calls.latest).toBe(1);
    expect(s.calls.requests).toEqual([]);
    expect(s.repo.settings.getJsonState<{ baselineId: number }>(s.feedKey)!.baselineId).toBe(100);
  } finally { await s.close(); }
});

test("TV sync keeps the policy of saved approvals when quality tiers change and still imports newer approvals", async () => {
  const s = await setup();
  try {
    s.setCatalog(catalog(true));
    await s.sync();
    s.records.set(101, sourceRequest(101));
    await s.sync();
    const origin = s.repo.tv.origins(s.instance, 101)[0]!;
    const request = s.repo.tv.requestById(origin.requestId)!;
    const savedPolicy = s.repo.tv.target(request.target_id)!.policy_json;

    const settings = s.repo.settings.ensureSettings();
    settings.movies.qualityPolicy.tiers = [{ source: "web", resolution: 1080 }];
    s.repo.settings.updateSettings(settings);
    const updatedPolicy = s.repo.settings.ensureSettings().movies.qualityPolicy;
    expect(JSON.parse(savedPolicy).tiers).not.toEqual(updatedPolicy.tiers);

    const expanded = catalog(true);
    expanded.episodes.push({ ...expanded.episodes[0]!, key: "tvdb:103",
      numbering: [{ ...expanded.episodes[0]!.numbering[0]!, episode: 3, absolute: 3 }] });
    s.setCatalog(expanded);
    s.records.set(102, sourceRequest(102));
    await s.sync();

    expect(s.repo.tv.origins(s.instance, 101).map(item => item.requestId)).toEqual([request.id]);
    expect(s.repo.tv.requestById(request.id)).toEqual(request);
    expect(s.repo.tv.target(request.target_id)!.policy_json).toBe(savedPolicy);
    expect(s.repo.tv.requestedEpisodes(request.id).map(episode => episode.key)).toEqual(["tvdb:101", "tvdb:102", "tvdb:103"]);
    const newer = s.repo.tv.requestById(s.repo.tv.origins(s.instance, 102)[0]!.requestId)!;
    expect(newer.target_id).not.toBe(request.target_id);
    expect(JSON.parse(s.repo.tv.target(newer.target_id)!.policy_json)).toEqual(updatedPolicy);
    expect(s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey)!.cursor).toBe(s.records.get(102)!.updatedAt);

    s.records.set(101, sourceRequest(101, { is4k: true }));
    await expect(s.sync()).rejects.toThrow("Seerr changed the resolution variant");
    expect(s.repo.tv.requestById(request.id)).toEqual(request);
  } finally { await s.close(); }
});

test("Tom and Jerry year/ordinal mismatch is retained per-show while healthy requests and cursor progress; metadata retry survives restart", async () => {
  const s = await setup();
  try {
    await s.sync();
    const tom = { ...catalog(true), key: "tvdb:72860", tvdbId: 72860, tmdbId: 340782, title: "Tom and Jerry", anime: false };
    tom.episodes = [0, 1940, 1950, 1960].map((season, index) => ({
      key: `tvdb:${7286000 + index}`, title: "Provider episode", airDate: "2099-01-01", runtimeMinutes: 7,
      numbering: [{ scheme: "tvdb:aired", season, episode: 1, absolute: index + 1, source: "sonarr:explicit-year-seasons" }],
    }));
    s.records.set(734, sourceRequest(734, { media: { tmdbId: 340782, tvdbId: 72860, externalServiceId: 834 },
      seasons: [1, 2, 3].map(seasonNumber => ({ seasonNumber, status: 2 })) }));
    s.records.set(735, sourceRequest(735));
    let resolved = false;
    s.services.catalog.resolveSeerr = async request => request.id === 734 ? structuredClone(resolved ? { ...tom,
      episodes: tom.episodes.slice(1).map((ep, index) => ({ ...ep, numbering: [{ ...ep.numbering[0]!, season: index + 1,
        source: "fixture:corrected-explicit-provider-numbering" }] })) } : tom) : catalog(true);
    await s.sync();
    expect(s.repo.tv.origins(s.instance, 734)).toEqual([]);
    expect(s.repo.tv.origins(s.instance, 735)).toHaveLength(1);
    const issue = tvSeerrMappingIssues(forStateRead(s.repo), s.instance)[0]!;
    expect(issue).toMatchObject({ requestId: 734, title: "Tom and Jerry", tmdbId: 340782, tvdbId: 72860,
      approvedSeasons: [1, 2, 3], catalogSeasons: [0, 1940, 1950, 1960] });
    expect(issue.reason).toContain("Explicit provider episode mapping is required");
    expect(s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey)!.cursor).toBe(s.records.get(735)!.updatedAt);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
    expect(JSON.stringify(issue)).not.toContain("private");
    s.reopen(); s.calls.requests.length = 0;
    s.services.source.changes = async since => ({ requests: [], through: new Date(Date.parse(since) + 60_000).toISOString() });
    await s.sync();
    expect(s.calls.requests).toEqual([734]);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)[0]!.firstSeenAt).toBe(issue.firstSeenAt);
    resolved = true;
    await s.sync();
    expect(s.calls.requests).toEqual([734, 734]);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)).toEqual([]);
    const origins = s.repo.tv.origins(s.instance, 734);
    expect(origins).toHaveLength(1);
    expect(s.repo.tv.requestedEpisodes(origins[0]!.requestId)).toHaveLength(3);
    await s.sync();
    expect(s.calls.requests).toEqual([734, 734]);
    expect(s.repo.tv.origins(s.instance, 734)).toEqual(origins);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
  } finally { await s.close(); }
});

test("Tom and Jerry episode crosswalk preserves all 161 approved identities across three incompatible provider groups and survives restart", async () => {
  const s = await setup();
  try {
    await s.sync();
    const tom: TvCatalogEntry = { ...catalog(true), key: "tvdb:72860", tvdbId: 72860, tmdbId: 340782, title: "Tom and Jerry", anime: false,
      episodes: Array.from({ length: 177 }, (_, index) => {
        const season = index < 46 ? 1940 : index < 114 ? 1950 : index < 161 ? 1960 : 0;
        const title = index === 1 ? "The Yankee Doodle Mouse" : index === 2 ? "The Zoot Cat" : index === 3 ? "The Hollywood Bowl" : `Short ${index}`;
        return { key: `tvdb:${7286000 + index}`, title, airDate: "2000-01-01", runtimeMinutes: 7,
          numbering: [{ scheme: "tvdb:aired", season, episode: index + 1, absolute: null }] };
      }) };
    s.records.set(734, sourceRequest(734, { media: { tmdbId: 340782, tvdbId: 72860, externalServiceId: 834 },
      seasons: [1, 2, 3].map(seasonNumber => ({ seasonNumber, status: 2 })) }));
    s.setCatalog(tom);
    const seasonFor = (index: number) => index < 114 ? 1 : index < 127 ? 2 : 3;
    s.services.source.season = async (tmdbId, seasonNumber) => ({ tmdbId, seasonNumber,
      episodes: tom.episodes.slice(0, 161).flatMap((ep, index) => seasonFor(index) === seasonNumber ? [{
        id: 8051000 + index, seasonNumber, episodeNumber: index + 1,
        title: index === 1 ? "Yankee Doodle Mouse" : index === 2 ? "Zoot Cat" : index === 3 ? "Tom and Jerry in the Hollywood Bowl" : ep.title,
        airDate: ep.airDate, runtimeMinutes: ep.runtimeMinutes, overview: "", tvdbId: null,
      }] : []) });
    let researched = 0;
    s.services.researchEpisodes = async input => { researched += input.sources.length; return input.sources.map(ep => ({ sourceId: ep.id,
      targetKey: `tvdb:${7286000 + ep.id - 8051000}`, reason: "Distinct title variant with the same date inside the verified work." })); };
    await s.sync();
    const origin = s.repo.tv.origins(s.instance, 734)[0]!;
    expect(s.repo.tv.requestedEpisodes(origin.requestId)).toHaveLength(161);
    expect(researched).toBe(3);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)).toEqual([]);
    const stored = s.repo.tv.entry(origin.entryId)!;
    expect(stored.episodes.filter(ep => ep.correspondences?.length)).toHaveLength(161);
    expect(stored.episodes.find(ep => ep.key === "tvdb:7286003")!.numbering).toMatchObject([
      { scheme: "tmdb:aired", season: 1, episode: 4 }, { scheme: "tvdb:aired", season: 1940, episode: 4 },
    ]);
    const queued = s.repo.jobs.listJobsByType("tv_acquire").length;
    expect(queued).toBeGreaterThan(0);
    s.reopen();
    await s.sync();
    expect(researched).toBe(3);
    expect(s.repo.tv.origins(s.instance, 734)).toHaveLength(1);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(queued);
    expect(s.repo.tv.requestedEpisodes(origin.requestId).some(ep => ep.numbering.some(n => n.scheme === "tvdb:aired" && n.season === 0))).toBe(false);
  } finally { await s.close(); }
});

test("matching season ordinals cannot broaden a partial provider season to a different canonical group", async () => {
  const s = await setup();
  try {
    await s.sync();
    const entry = { ...catalog(true), anime: false };
    s.setCatalog(entry);
    s.records.set(101, sourceRequest(101, { seasons: [{ seasonNumber: 1, status: 2 }] }));
    const source = entry.episodes.find(ep => ep.key === "tvdb:201")!;
    s.services.source.season = async (tmdbId, seasonNumber) => ({ tmdbId, seasonNumber, episodes: [{ id: 99,
      seasonNumber, episodeNumber: 1, title: source.title, airDate: source.airDate, runtimeMinutes: source.runtimeMinutes, overview: "", tvdbId: 201 }] });
    await s.sync();
    const origin = s.repo.tv.origins(s.instance, 101)[0]!;
    expect(s.repo.tv.requestedEpisodes(origin.requestId).map(ep => ep.key)).toEqual(["tvdb:201"]);
  } finally { await s.close(); }
});

test("unresolved episode research retains the whole approval without blocking a healthy sibling", async () => {
  const s = await setup();
  try {
    await s.sync();
    s.setCatalog({ ...catalog(true), anime: false });
    s.records.set(101, sourceRequest(101)); s.records.set(102, sourceRequest(102));
    let read = 0;
    s.services.source.season = async (tmdbId, seasonNumber) => ({ tmdbId, seasonNumber, episodes: [{
      id: ++read, seasonNumber, episodeNumber: 1, title: "Metadata variant", airDate: "2099-01-01", runtimeMinutes: 24, overview: "", tvdbId: null,
    }] });
    s.services.researchEpisodes = async input => input.sources.map(ep => ({ sourceId: ep.id, targetKey: ep.id === 1 ? null : "tvdb:101", reason: "Reviewed metadata." }));
    await s.sync();
    expect(s.repo.tv.origins(s.instance, 101)).toEqual([]);
    expect(s.repo.tv.origins(s.instance, 102)).toHaveLength(1);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance).map(issue => issue.requestId)).toEqual([101]);
  } finally { await s.close(); }
});

test("one unresolved approved season cannot silently truncate a partially matching Seerr approval", async () => {
  const s = await setup();
  try {
    await s.sync();
    s.records.set(101, sourceRequest(101, { seasons: [{ seasonNumber: 1, status: 2 }, { seasonNumber: 9, status: 2 }] }));
    await s.sync();
    expect(s.repo.tv.origins(s.instance, 101)).toEqual([]);
    expect(s.nativeOutbox()).toEqual([]);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)[0]!.approvedSeasons).toEqual([1, 9]);
    s.services.source.changes = async since => ({ requests: [], through: since });
    s.records.set(101, sourceRequest(101, { status: 3 }));
    await s.sync();
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)).toEqual([]);
    expect(s.repo.settings.getJsonState<unknown[]>(tvSeerrMappingKey(s.instance))).toEqual([]);
  } finally { await s.close(); }
});

test("deferred mapping read failures retain approval without blocking another healthy request", async () => {
  const s = await setup();
  try {
    await s.sync();
    s.records.set(101, sourceRequest(101, { seasons: [{ seasonNumber: 1940, status: 2 }] }));
    await s.sync();
    const before = tvSeerrMappingIssues(forStateRead(s.repo), s.instance)[0]!;
    s.records.set(102, sourceRequest(102));
    s.setCatalog(catalog(true));
    const healthy = s.records.get(102)!;
    s.services.source.changes = async () => ({ requests: [structuredClone(healthy)], through: healthy.updatedAt });
    s.services.source.request = async id => { s.calls.requests.push(id); throw new TvUpstreamError("seerr", "HTTP 404", 404); };
    await s.sync();
    expect(s.repo.tv.origins(s.instance, 102)).toHaveLength(1);
    expect(s.repo.tv.origins(s.instance, 101)).toEqual([]);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)[0]).toMatchObject({ requestId: 101, firstSeenAt: before.firstSeenAt, approvedSeasons: [1940] });
    expect(s.calls.requests).toEqual([101]);
    expect(s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey)!.cursor).toBe(s.records.get(102)!.updatedAt);
    const corrected = sourceRequest(101);
    s.services.source.changes = async since => ({ requests: [corrected], through: since });
    await s.sync();
    expect(s.calls.requests).toEqual([101]);
    expect(s.calls.catalogs).toEqual([101, 102, 101]);
    expect(s.repo.tv.origins(s.instance, 101)).toHaveLength(1);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)).toEqual([]);
  } finally { await s.close(); }
});

test("mapping retry metadata reads are bounded and oldest unprocessed approval is not starved", async () => {
  const s = await setup();
  try {
    await s.sync();
    const stamp = "2000-01-01T00:00:00.000Z";
    const issues = Array.from({ length: 10 }, (_, i) => ({ requestId: 101 + i, title: `Unmapped ${i}`, tmdbId: 101,
      tvdbId: 307375, approvedSeasons: [1940], catalogSeasons: [1, 2, 3], reason: "Explicit provider mapping needed", firstSeenAt: stamp, lastAttemptAt: stamp }));
    for (const issue of issues) s.records.set(issue.requestId, sourceRequest(issue.requestId, { seasons: [{ seasonNumber: 1940, status: 2 }] }));
    s.repo.settings.setJsonState(tvSeerrMappingKey(s.instance), issues);
    s.services.source.changes = async since => ({ requests: [], through: since });
    await s.sync();
    expect(s.calls.requests).toEqual([101, 102, 103, 104, 105, 106, 107, 108]);
    await s.sync();
    expect(s.calls.requests.slice(8, 10)).toEqual([109, 110]);
    expect(s.calls.requests).toHaveLength(16);
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)).toHaveLength(10);
    expect(s.nativeOutbox()).toEqual([]);
  } finally { await s.close(); }
});

test("failure to persist unresolved mapping prevents cursor advancement and does not discard approval", async () => {
  const s = await setup();
  try {
    await s.sync();
    const feed = s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey);
    s.records.set(101, sourceRequest(101, { seasons: [{ seasonNumber: 1940, status: 2 }] }));
    s.db.exec(`CREATE TRIGGER fail_mapping_intent BEFORE INSERT ON app_state
      WHEN NEW.key LIKE 'tv-seerr-season-mapping:%'
      BEGIN SELECT RAISE(ABORT,'mapping intent persistence failure'); END`);
    await expect(s.sync()).rejects.toThrow("mapping intent persistence failure");
    expect(s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey)).toEqual(feed);
    expect(s.repo.tv.origins(s.instance, 101)).toEqual([]);
    s.db.exec("DROP TRIGGER fail_mapping_intent");
    await s.sync();
    expect(tvSeerrMappingIssues(forStateRead(s.repo), s.instance)[0]!.requestId).toBe(101);
    expect(s.repo.settings.getJsonState<{ cursor: string }>(s.feedKey)!.cursor).toBe(s.records.get(101)!.updatedAt);
  } finally { await s.close(); }
});

test("normal TV sync hydrates three old unmodified origins per pass, persists its cursor and changes artwork only", async () => {
  const s = await setup();
  try {
    const connection = { url: s.repo.settings.ensureSettings().tv.sonarrUrl, apiKey: s.repo.settings.ensureSettings().tv.sonarrApiKey };
    const instance = sonarrInstance(connection.url);
    const user = s.repo.identity.upsertUser({ provider: "local", providerUserId: "old-artwork", username: "Old viewer", isAdmin: false });
    const ids: number[] = [];
    for (let number = 1; number <= 4; number++) {
      const entry = { ...catalog(), key: `tvdb:${1000 + number}`, tvdbId: 1000 + number, tmdbId: 2000 + number,
        refs: [{ provider: "sonarr" as const, id: String(number), instance, source: "sonarr:series" }] };
      ids.push(s.repo.tv.recordSelection({ userId: user.id, entry, policy: {}, episodeKeys: [entry.episodes[0]!.key],
        origin: { instance: s.instance, externalRequestId: number, source: { request: sourceRequest(number) } } }).entryId);
    }
    s.db.query("UPDATE tv_entries SET metadata_json=json_remove(metadata_json,'$.posterUrl')").run();
    expect(s.repo.tv.entry(ids[0]!)!.posterUrl).toBeNull();
    const originalMetadata = ids.map(id => s.repo.tv.entry(id)!);
    const unchanged = () => ["tv_entry_refs", "tv_episodes", "tv_episode_numbering", "tv_target_keys", "lifecycle_publication_scopes",
      "tv_request_keys", "lifecycle_requests", "lifecycle_request_items", "tv_attempt_keys", "lifecycle_acquisitions", "lifecycle_acquisition_items"]
      .map(table => s.db.query(`SELECT * FROM ${table}`).all());
    const before = unchanged();
    const calls: number[] = [];
    s.services.catalog = new SonarrCatalog(connection, async (input, init) => {
      expect(s.db.inTransaction).toBe(false);
      const url = new URL(String(input));
      expect(init?.method).toBe("GET");
      const number = Number(/^\/base\/api\/v3\/series\/([1-4])$/.exec(url.pathname)?.[1]);
      expect(number).toBeGreaterThan(0); calls.push(number);
      return Response.json({ id: number, tvdbId: 1000 + number, tmdbId: 2000 + number, title: "Provider title must not overwrite work", seriesType: "standard",
        images: [{ coverType: "poster", url: "/MediaCover/private.jpg", remoteUrl: `https://artworks.thetvdb.com/banners/posters/${number}.jpg` }] });
    });
    s.services.source.changes = async since => ({ requests: [], through: since });
    await s.sync();
    expect(calls).toEqual([1, 2, 3]);
    expect(s.repo.tv.entry(ids[3]!)!.posterUrl).toBeNull();
    expect(s.repo.settings.getJsonState<number>(`tv-artwork-cursor:${instance}`)).toBe(ids[2]!);
    s.reopen();
    await s.sync();
    expect(calls).toEqual([1, 2, 3, 4]);
    expect(unchanged()).toEqual(before);
    for (const [index, id] of ids.entries()) {
      const entry = s.repo.tv.entry(id)!;
      expect(entry.posterUrl).toBe(`https://artworks.thetvdb.com/banners/posters/${index + 1}.jpg`);
      expect({ ...entry, posterUrl: null }).toEqual({ ...originalMetadata[index]!, posterUrl: null });
    }
    s.repo.tv.upsertEntry({ ...originalMetadata[0]!, posterUrl: null });
    expect(s.repo.tv.entry(ids[0]!)!.posterUrl).toBe("https://artworks.thetvdb.com/banners/posters/1.jpg");
    const count = calls.length;
    s.repo.tv.entries(); s.repo.tv.availableCatalog("", 50);
    expect(calls).toHaveLength(count);
    expect(s.nativeOutbox()).toEqual([]);
  } finally { await s.close(); }
});

test.each(["identity", "refs", "configuration", "cancelled"] as const)("artwork hydration refuses stale writes after %s changes during I/O", async change => {
  const s = await setup();
  try {
    const settings = s.repo.settings.ensureSettings(), connection = { url: settings.tv.sonarrUrl, apiKey: settings.tv.sonarrApiKey };
    const instance = sonarrInstance(connection.url);
    const entry = s.repo.tv.upsertEntry({ ...catalog(), refs: [{ provider: "sonarr", id: "7", instance, source: "sonarr:series" }] });
    const catalogReader = new SonarrCatalog(connection, async () => {
      if (change === "identity") s.db.query("UPDATE tv_entries SET metadata_json=json_set(metadata_json,'$.tmdbId',999) WHERE id=?").run(entry.id);
      if (change === "refs") s.db.query("UPDATE tv_entry_refs SET external_id='8' WHERE provider='sonarr'").run();
      if (change === "configuration") { settings.tv.sonarrApiKey = "rotated"; s.repo.settings.updateSettings(settings); }
      if (change === "cancelled") s.repo.jobs.markJobCancelled(s.repo.jobs.listJobsByType("tv_sync")[0]!.id);
      return Response.json({ id: 7, tvdbId: entry.tvdbId, tmdbId: entry.tmdbId, title: "Known", seriesType: "standard",
        images: [{ coverType: "poster", remoteUrl: "https://artworks.thetvdb.com/banners/posters/p.jpg" }] });
    });
    s.services.catalog = catalogReader;
    if (["configuration", "cancelled"].includes(change)) {
      await expect(s.sync()).rejects.toThrow();
      if (change === "cancelled") expect(s.repo.jobs.listJobsByType("tv_sync")[0]?.status).toBe("cancelled");
      expect(s.repo.settings.getJsonState(`tv-artwork-cursor:${instance}`)).toBeNull();
    } else await s.sync();
    expect(s.repo.tv.entry(entry.id)!.posterUrl).toBeNull();
    expect(s.nativeOutbox()).toEqual([]);
  } finally { await s.close(); }
});

test("artwork retry after rollback cannot bind old artwork to a changed reference", async () => {
  const s = await setup();
  try {
    const connection = { url: s.repo.settings.ensureSettings().tv.sonarrUrl, apiKey: s.repo.settings.ensureSettings().tv.sonarrApiKey };
    const instance = sonarrInstance(connection.url);
    const entry = s.repo.tv.upsertEntry({ ...catalog(), refs: [{ provider: "sonarr", id: "7", instance, source: "sonarr:series" }] });
    let calls = 0;
    s.db.exec("CREATE TRIGGER reject_art BEFORE UPDATE ON tv_entries BEGIN SELECT RAISE(ABORT,'art rollback'); END");
    const reader = new SonarrCatalog(connection, async () => {
      calls++;
      return Response.json({ id: 7, tvdbId: entry.tvdbId, tmdbId: entry.tmdbId, title: "Known", seriesType: "standard",
        images: [{ coverType: "poster", remoteUrl: "https://artworks.thetvdb.com/banners/posters/old.jpg" }] });
    });
    s.services.catalog = reader;
    await expect(s.sync()).rejects.toThrow("art rollback");
    expect(s.repo.settings.getJsonState(`tv-artwork-cursor:${instance}`) ?? null).toBeNull();
    s.db.exec("DROP TRIGGER reject_art");
    s.db.query("UPDATE tv_entry_refs SET external_id='8' WHERE provider='sonarr'").run();
    await s.sync();
    expect(calls).toBe(2);
    expect(s.repo.tv.entry(entry.id)!.posterUrl).toBeNull();
  } finally { await s.close(); }
});

test("selected TVDB seasons fan out to separate anime origins with stable IDs and no overlapping acquisition repeats", async () => {
  const s = await setup();
  try {
    await s.sync();
    s.records.set(101, sourceRequest(101, { seasons: [
      { seasonNumber: 1, status: 2 }, { seasonNumber: 2, status: 2 }, { seasonNumber: 3, status: 1 },
    ] }));
    await s.sync();
    const origins = s.repo.tv.origins(s.instance, 101);
    expect(origins).toHaveLength(2);
    expect(origins.map((origin) => s.repo.tv.entry(origin.entryId)!.key)).toEqual(["anidb:1001", "anidb:1002"]);
    expect(origins.map((origin) => s.repo.tv.entry(origin.entryId)!.tvdbId)).toEqual([307375, 307375]);
    const episodeIds = origins.map((origin) => s.repo.tv.requestedEpisodeIds(origin.requestId));
    expect(origins.flatMap((origin) => s.repo.tv.requestedEpisodes(origin.requestId).map((ep) => ep.key))).toEqual(["tvdb:101", "tvdb:102", "tvdb:201", "tvdb:202"]);
    expect(origins.every((origin) => origin.externalRequestId === 101 && origin.instance === s.instance)).toBe(true);
    expect(origins[0]!.source).toMatchObject({ request: { id: 101, media: { tvdbId: 307375 } } });
    expect(origins[0]!.source).not.toHaveProperty("episodeLimit");
    expect(s.repo.tv.entry(origins[0]!.entryId)!.relations[0]!.source).toBe("anilist:exact-ID:fixture");
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(2);
    expect(s.nativeOutbox()).toHaveLength(2);
    for (const origin of origins)
      for (const acquisition of s.repo.tv.acquisitions(s.repo.tv.requestById(origin.requestId)!.target_id))
        s.repo.tv.finishAcquisition(acquisition.id);
    await s.sync();
    await s.sync();
    expect(s.repo.tv.origins(s.instance, 101)).toEqual(origins);
    expect(origins.map((origin) => s.repo.tv.requestedEpisodeIds(origin.requestId))).toEqual(episodeIds);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(2);
    expect(s.nativeOutbox()).toHaveLength(2);
    expect(s.count("books")).toBe(0);
    expect(s.count("sessions")).toBe(0);
  } finally { await s.close(); }
});

test("Seerr principal mapping uses exact Plex ID, never a matching display name or requester privileges", async () => {
  const s = await setup();
  try {
    const owner = s.repo.identity.upsertUser({ provider: "plex", providerUserId: "12345", username: "owner", isAdmin: true });
    await s.sync();
    s.records.set(101, sourceRequest(101, { requestedBy: { id: 10, plexId: 12345, displayName: "Not owner" } }));
    s.records.set(102, sourceRequest(102, { requestedBy: { id: 11, plexId: 88888, displayName: "owner", username: "owner" } }));
    await s.sync();
    const linked = s.repo.tv.origins(s.instance, 101)[0]!;
    const unlinked = s.repo.tv.origins(s.instance, 102)[0]!;
    expect(s.repo.tv.requestById(linked.requestId)!.user_id).toBe(owner.id);
    const fallback = s.repo.identity.getUserById(s.repo.tv.requestById(unlinked.requestId)!.user_id)!;
    expect(fallback.id).not.toBe(owner.id);
    expect(fallback.provider).toBe("local");
    expect(fallback.provider_user_id).toBe(`seerr:${s.instance}:11`);
    expect(fallback.is_admin).toBe(0);
    expect(s.repo.identity.getUserById(owner.id)!.is_admin).toBe(1);
    expect(s.count("sessions")).toBe(0);
  } finally { await s.close(); }
});

test("a second anime fanout outbox failure rolls back both origins, memberships, principals, jobs and retention atomically", async () => {
  const s = await setup();
  try {
    await s.sync();
    const before = s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey);
    s.records.set(101, sourceRequest(101, { seasons: [{ seasonNumber: 1, status: 2 }, { seasonNumber: 2, status: 2 }] }));
    s.db.exec(`CREATE TRIGGER fail_tv_outbox BEFORE INSERT ON job_executions
      WHEN (SELECT type FROM jobs WHERE id=NEW.job_id)='tv_acquire'
        AND (SELECT COUNT(*) FROM lifecycle_acquisitions)=2
      BEGIN SELECT RAISE(ABORT,'injected second TV outbox failure'); END`);
    await expect(s.sync()).rejects.toThrow("second TV outbox failure");
    for (const table of ["tv_entries", "tv_episodes", "tv_entry_episodes", "tv_request_origins", "lifecycle_requests", "tv_target_keys", "lifecycle_acquisitions", "retention_resources", "users"])
      expect(s.count(table)).toBe(0);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
    expect(s.nativeOutbox()).toEqual([]);
    expect(s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)).toEqual(before);
    s.db.exec("DROP TRIGGER fail_tv_outbox");
    await s.sync();
    expect(s.repo.tv.origins(s.instance, 101)).toHaveLength(2);
    expect(s.nativeOutbox()).toHaveLength(2);
    expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { await s.close(); }
});

test("SQLite retries a failed durable TV cursor after crosswalk/fanout without repeating research or duplicating requests", async () => {
  const s = await setup();
  let runtime: Awaited<ReturnType<typeof testWorker>> | undefined;
  try {
    const before = { baselineId: 100, cursor: new Date().toISOString() };
    s.repo.settings.setJsonState(s.feedKey, before);
    s.setCatalog(catalog(true));
    let seasonReads = 0, researchCalls = 0;
    s.services.source.season = async (tmdbId, seasonNumber) => {
      seasonReads++;
      return { tmdbId, seasonNumber, episodes: catalog(true).episodes.filter(ep => ep.numbering.some(n => n.scheme === "tvdb:aired" && n.season === seasonNumber)).map(ep => ({
        id: Number(ep.key.slice(5)), seasonNumber, episodeNumber: ep.numbering[0]!.episode!, title: `Metadata variant: ${ep.title}`,
        airDate: ep.airDate, runtimeMinutes: ep.runtimeMinutes, overview: "", tvdbId: null,
      })) };
    };
    s.services.researchEpisodes = async input => {
      researchCalls++;
      return input.sources.map(ep => ({ sourceId: ep.id, targetKey: `tvdb:${ep.id}`, reason: "Independently reviewed the provider title variant." }));
    };
    s.records.set(101, sourceRequest(101, { seasons: [{ seasonNumber: 1, status: 2 }, { seasonNumber: 2, status: 2 }] }));
    s.db.exec(`CREATE TRIGGER fail_tv_cursor BEFORE UPDATE ON app_state WHEN NEW.key='${s.feedKey}'
      BEGIN SELECT RAISE(ABORT,'injected TV cursor failure'); END`);
    s.db.exec(`CREATE TRIGGER fail_tv_crosswalk_import BEFORE INSERT ON tv_request_origins
      BEGIN SELECT RAISE(ABORT,'injected crosswalk import failure'); END`);
    const job = s.repo.jobs.createJob({ type: "tv_sync", maxAttempts: 1 });

    runtime = await testWorker(s.context);
    const until = async (status: "failed" | "succeeded", errorIncludes?: string) => {
      const deadline = Date.now() + 7000;
      while (s.repo.jobs.getJob(job.id)?.status !== status || (errorIncludes && !s.repo.jobs.getJob(job.id)?.error?.includes(errorIncludes))) {
        await runtime!.reconcile();
        if (Date.now() > deadline) throw new Error(`TV sync did not become ${status}: ${JSON.stringify(s.repo.jobs.getJob(job.id))}`);
        await Bun.sleep(15);
      }
    };
    await until("failed");
    expect(s.repo.jobs.getJob(job.id)?.error).toBe("tv_sync-failed");
    expect(s.repo.tv.origins(s.instance, 101)).toEqual([]);
    expect(s.count("tv_episodes")).toBe(0);
    expect(researchCalls).toBe(1);
    s.db.exec("DROP TRIGGER fail_tv_crosswalk_import");
    await runtime.stop(); runtime = undefined;
    s.reopen();
    s.repo.jobs.retryJob(job.id);
    runtime = await testWorker(s.context);
    await until("failed");
    expect(s.repo.jobs.getJob(job.id)?.error).toBe("tv_sync-failed");
    const runId = s.repo.jobs.getJobExecution(job.id)!.run_id;
    const origins = s.repo.tv.origins(s.instance, 101);
    expect(origins).toHaveLength(2);
    expect(s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)).toEqual(before);
    expect(s.calls.catalogs).toEqual([101, 101]);
    s.db.exec("DROP TRIGGER fail_tv_cursor");
    await runtime.stop(); runtime = undefined;
    s.reopen();
    s.repo.jobs.retryJob(job.id);
    runtime = await testWorker(s.context);
    await until("succeeded");
    expect(s.repo.jobs.getJobExecution(job.id)!.run_id).toBe(runId);
    expect(s.repo.tv.origins(s.instance, 101)).toEqual(origins);
    expect(s.calls.catalogs).toEqual([101, 101, 101]);
    expect(s.calls.enrich).toBe(3);
    expect(seasonReads).toBe(6);
    expect(researchCalls).toBe(1);
    expect(s.repo.tv.requestedEpisodes(origins[0]!.requestId)[0]!.correspondences).toHaveLength(1);
    expect(s.repo.tv.requests()).toHaveLength(2);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
    expect(s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)!.cursor > before.cursor).toBe(true);
    expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test("a changed historical approval expands existing and newly approved seasons with stable identities and no unapproved fanout", async () => {
  const s = await setup();
  try {
    s.setCatalog(beforeSecondEpisode());
    await s.sync({ backfillRequestIds: [100] });
    const origin = s.repo.tv.origins(s.instance, 100)[0]!;
    const targetId = s.repo.tv.requestById(origin.requestId)!.target_id;
    const selectedIds = s.repo.tv.requestedEpisodeIds(origin.requestId);
    expect(selectedIds).toHaveLength(1);
    expect(s.repo.tv.requestedEpisodes(origin.requestId)[0]!.key).toBe("tvdb:101");
    for (const acquisition of s.repo.tv.acquisitions(targetId)) s.repo.tv.finishAcquisition(acquisition.id);
    const before = s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)!;
    const reordered = catalog();
    reordered.episodes.reverse();
    s.setCatalog(reordered);
    s.records.set(100, sourceRequest(100, { seasons: [
      { seasonNumber: 1, status: 2 }, { seasonNumber: 2, status: 5 }, { seasonNumber: 3, status: 1 },
    ], updatedAt: new Date(Date.parse(before.cursor) + 60_000).toISOString() }));
    await s.sync();
    const expanded = s.repo.tv.origins(s.instance, 100);
    expect(expanded).toHaveLength(2);
    const original = expanded.find((item) => item.entryId === origin.entryId)!;
    expect(original).toMatchObject({ requestId: origin.requestId, instance: origin.instance, externalRequestId: 100, createdAt: origin.createdAt });
    expect(s.repo.tv.requestById(original.requestId)!.target_id).toBe(targetId);
    expect(s.repo.tv.requestedEpisodeIds(original.requestId)).toContain(selectedIds[0]!);
    expect(s.repo.tv.requestedEpisodes(original.requestId).map((ep) => ep.key).sort()).toEqual(["tvdb:101", "tvdb:102"]);
    expect(expanded.flatMap((item) => s.repo.tv.requestedEpisodes(item.requestId).map((ep) => ep.key)).sort())
      .toEqual(["tvdb:101", "tvdb:102", "tvdb:201", "tvdb:202"]);
    expect(expanded.every((item) => !("episodeLimit" in (item.source as object)))).toBe(true);
    expect(s.repo.tv.entry(expanded.find((item) => item.entryId !== origin.entryId)!.entryId)!.key).toBe("anidb:1002");
    const expandedIds = expanded.map((item) => s.repo.tv.requestedEpisodeIds(item.requestId));
    await s.sync();
    expect(s.repo.tv.origins(s.instance, 100)).toEqual(expanded);
    expect(expanded.map((item) => s.repo.tv.requestedEpisodeIds(item.requestId))).toEqual(expandedIds);
    expect(s.calls.requests).toEqual([100]);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(3);
    expect(s.nativeOutbox()).toHaveLength(3);
    expect(s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey))
      .toEqual({ baselineId: before.baselineId, cursor: s.records.get(100)!.updatedAt });
  } finally { await s.close(); }
});

test("empty sync skips historical origins; targeted backfill expands only changed approved seasons and deduplicates IDs", async () => {
  const s = await setup();
  try {
    s.records.clear();
    const catalogs = new Map<number, TvCatalogEntry>();
    for (const [id, season, count] of [[721, 2, 13], [713, 1, 25], [726, 1, 10]] as const) {
      const entry = catalog();
      entry.anime = false;
      entry.tvdbId = 307_000 + id; entry.tmdbId = 101_000 + id; entry.key = `tvdb:${entry.tvdbId}`;
      entry.episodes = Array.from({ length: count }, (_, index) => ({
        key: `tvdb:${id * 1000 + index + 1}`, title: "Episode", airDate: "2016-01-01", runtimeMinutes: 24,
        numbering: [{ scheme: "tvdb:aired", season, episode: index + 1, absolute: index + 1, source: `${entry.key}:aired` }],
      }));
      entry.episodes.push({ key: `tvdb:${id * 1000 + 999}`, title: "Unapproved season", airDate: "2016-01-01", runtimeMinutes: 24,
        numbering: [{ scheme: "tvdb:aired", season: 3, episode: 1, absolute: 999, source: `${entry.key}:aired` }] });
      catalogs.set(id, entry);
      s.records.set(id, sourceRequest(id, { media: { tvdbId: entry.tvdbId, tmdbId: entry.tmdbId },
        seasons: [{ seasonNumber: season, status: 2 }, { seasonNumber: 3, status: 1 }] }));
    }
    let expanded = false;
    s.services.catalog.resolveSeerr = async (request) => {
      s.calls.catalogs.push(request.id);
      const entry = structuredClone(catalogs.get(request.id)!);
      if (!expanded && request.id !== 726) entry.episodes = entry.episodes.filter(ep => ep.numbering[0]!.episode === 1);
      return entry;
    };
    const ids = [721, 713, 726];
    await s.sync({ backfillRequestIds: ids });
    const old = ids.map(id => s.repo.tv.origins(s.instance, id)[0]!);
    const targets = old.map(origin => s.repo.tv.requestById(origin.requestId)!.target_id);
    const firstIds = old.map((origin) => s.repo.tv.requestedEpisodeIds(origin.requestId)[0]!);
    expect(old.map((origin) => s.repo.tv.requestedEpisodeIds(origin.requestId).length)).toEqual([1, 1, 10]);
    for (const target of targets)
      for (const acquisition of s.repo.tv.acquisitions(target)) s.repo.tv.finishAcquisition(acquisition.id);
    expect(s.calls.requests).toEqual(ids);
    expect(s.nativeOutbox()).toHaveLength(3);
    expanded = true;
    s.reopen();
    s.calls.requests.length = s.calls.catalogs.length = 0;
    s.records.set(700, sourceRequest(700));
    s.services.source.changes = async (since) => ({ requests: [], through: new Date(Date.parse(since) + 60_000).toISOString() });
    const before = s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)!;
    {
      using origins = spyOn(TvRepo.prototype, "origins");
      await s.sync();
      expect(origins).not.toHaveBeenCalled();
    }
    expect(s.calls.requests).toEqual([]);
    expect(s.calls.catalogs).toEqual([]);
    expect(old.map(origin => s.repo.tv.requestedEpisodeIds(origin.requestId).length)).toEqual([1, 1, 10]);
    expect(s.nativeOutbox()).toHaveLength(3);
    await s.sync({ backfillRequestIds: [713, 721, 713, 726] });
    expect(old.map((origin) => s.repo.tv.requestedEpisodeIds(origin.requestId).length)).toEqual([13, 25, 10]);
    expect(targets.map(target => s.repo.tv.acquisitions(target).length)).toEqual([2, 2, 1]);
    expect(s.calls.requests).toEqual([713, 721, 726]);
    expect(s.calls.catalogs).toEqual([713, 721, 726]);
    for (const [index, origin] of old.entries()) {
      expect(s.repo.tv.origins(s.instance, origin.externalRequestId)[0]!).toMatchObject({ requestId: origin.requestId, entryId: origin.entryId });
      expect(s.repo.tv.origins(s.instance, origin.externalRequestId)[0]!.source).not.toHaveProperty("episodeLimit");
      expect(s.repo.tv.requestedEpisodeIds(origin.requestId)).toContain(firstIds[index]!);
      expect(s.repo.tv.requestedEpisodes(origin.requestId).some((ep) => ep.numbering.some((number) => number.season === 3))).toBe(false);
    }
    expect(s.repo.tv.origins(s.instance, 700)).toEqual([]);
    expect(s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey))
      .toEqual({ baselineId: 726, cursor: new Date(Date.parse(before.cursor) + 60_000).toISOString() });
    await s.sync();
    expect(s.calls.requests).toEqual([713, 721, 726]);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(5);
    expect(s.nativeOutbox()).toHaveLength(5);
    expect(s.calls.latest).toBe(1);
  } finally { await s.close(); }
});

test("a malformed targeted backfill leaves cursor, approved intent and acquisition outbox unchanged", async () => {
  const s = await setup();
  try {
    s.setCatalog(catalog(true));
    await s.sync({ backfillRequestIds: [100] });
    const origin = s.repo.tv.origins(s.instance, 100)[0]!;
    const before = s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)!;
    const selectedIds = s.repo.tv.requestedEpisodeIds(origin.requestId);
    for (const invalid of [sourceRequest(999), { ...sourceRequest(100), seasons: undefined } as unknown as SeerrTvRequest]) {
      s.services.source.request = async () => structuredClone(invalid);
      await expect(s.sync({ backfillRequestIds: [100] })).rejects.toThrow();
      expect(s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)).toEqual(before);
      expect(s.repo.tv.origins(s.instance, 100)).toEqual([origin]);
      expect(s.repo.tv.requestedEpisodeIds(origin.requestId)).toEqual(selectedIds);
      expect(s.nativeOutbox()).toEqual([]);
      expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
    }
  } finally { await s.close(); }
});

test("future-only membership loss retains intent and cursor; recovery restores the whole approved season without acquisition", async () => {
  for (const growing of [true, false]) for (const failure of ["missing-provider-episode", "unapproved-season"] as const) {
    const s = await setup();
    try {
      s.setCatalog(growing ? beforeSecondEpisode(true) : catalog(true));
      await s.sync({ backfillRequestIds: [100] });
      const origin = s.repo.tv.origins(s.instance, 100)[0]!;
      const selectedIds = s.repo.tv.requestedEpisodeIds(origin.requestId);
      const before = s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)!;
      expect(s.repo.tv.requestedEpisodes(origin.requestId).map((ep) => ep.key)).toEqual(growing ? ["tvdb:101"] : ["tvdb:101", "tvdb:102"]);
      if (failure === "missing-provider-episode") {
        const missing = catalog(true);
        missing.episodes = missing.episodes.filter((ep) => ep.key !== "tvdb:101");
        s.setCatalog(missing);
      } else {
        s.records.set(100, sourceRequest(100, { seasons: [{ seasonNumber: 2, status: 2 }] }));
      }
      await expect(s.sync()).rejects.toThrow("retaining the existing scope");
      expect(s.repo.settings.getJsonState<{ baselineId: number; cursor: string }>(s.feedKey)).toEqual(before);
      expect(s.repo.tv.requestedEpisodeIds(origin.requestId)).toEqual(selectedIds);
      expect(s.repo.tv.origins(s.instance, 100)).toEqual([origin]);
      expect(s.repo.tv.entries()).toHaveLength(1);
      expect(s.calls.enrich).toBe(1);
      expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
      expect(s.nativeOutbox()).toEqual([]);
      s.setCatalog(catalog(true));
      s.records.set(100, sourceRequest(100));
      await s.sync();
      expect(s.repo.tv.requestedEpisodeIds(origin.requestId)).toHaveLength(2);
      expect(s.repo.tv.requestedEpisodeIds(origin.requestId)).toContain(selectedIds[0]!);
      expect(s.repo.tv.missingEpisodes(origin.requestId)).toHaveLength(2);
      expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
      expect(s.repo.tv.origins(s.instance, 100)[0]!.source).not.toHaveProperty("episodeLimit");
    } finally { await s.close(); }
  }
});

test("generic TV requests include whole approved seasons beyond 50 episodes and retain stable future/undated intent across updates", async () => {
  const s = await setup();
  try {
    const entry = catalog();
    entry.anime = false;
    entry.episodes = [...Array.from({ length: 62 }, (_, index) => ({
      key: `tvdb:${10_001 + index}`, title: "Episode", airDate: index === 59 ? null : index >= 60 ? "2099-01-01" : "2016-01-01",
      runtimeMinutes: 24, numbering: [{ scheme: "tvdb:aired", season: 1, episode: index + 1, absolute: index + 1, source: "tvdb:307375:aired" }],
    })), ...entry.episodes.filter((ep) => ep.numbering.some((number) => number.season !== 1))];
    s.setCatalog(entry);
    s.records.set(100, sourceRequest(100, { seasons: [
      { seasonNumber: 1, status: 2 }, { seasonNumber: 2, status: 5 }, { seasonNumber: 3, status: 1 },
    ] }));
    await s.sync({ backfillRequestIds: [100] });
    const origin = s.repo.tv.origins(s.instance, 100)[0]!;
    expect(s.repo.tv.origins(s.instance, 100)).toHaveLength(1);
    expect(s.repo.tv.entry(origin.entryId)!.key).toBe(entry.key);
    const initial = s.repo.tv.requestedEpisodes(origin.requestId);
    expect(initial).toHaveLength(64);
    expect(initial.some((ep) => ep.key === "tvdb:301")).toBe(false);
    expect(initial.filter((ep) => !ep.airDate || Date.parse(ep.airDate) > Date.now())).toHaveLength(4);
    const initialIds = new Map(initial.map((ep) => [ep.key, ep.id]));
    for (const acquisition of s.repo.tv.acquisitions(s.repo.tv.requestById(origin.requestId)!.target_id)) s.repo.tv.finishAcquisition(acquisition.id);
    entry.episodes.push({ key: "tvdb:10063", title: "Upcoming episode", airDate: "2099-01-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 1, episode: 63, absolute: 63, source: "tvdb:307375:aired" }] });
    entry.episodes.push({ key: "tvdb:302", title: "Not approved", airDate: "2016-01-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 3, episode: 2, absolute: 302, source: "tvdb:307375:aired" }] });
    s.setCatalog(entry);
    await s.sync();
    const withFuture = s.repo.tv.requestedEpisodes(origin.requestId);
    expect(withFuture).toHaveLength(65);
    expect(withFuture.some((ep) => ep.key === "tvdb:10063")).toBe(true);
    expect(withFuture.some((ep) => ["tvdb:301", "tvdb:302"].includes(ep.key))).toBe(false);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(2);
    entry.episodes.find((ep) => ep.key === "tvdb:10063")!.airDate = "2016-01-01";
    entry.episodes.find((ep) => ep.key === "tvdb:10060")!.airDate = "2016-01-01";
    s.setCatalog(entry);
    await s.sync();
    await s.sync();
    expect(s.repo.tv.requestedEpisodes(origin.requestId)).toHaveLength(65);
    for (const episode of s.repo.tv.requestedEpisodes(origin.requestId)) {
      if (initialIds.has(episode.key)) expect(episode.id).toBe(initialIds.get(episode.key)!);
    }
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(4);
    expect(s.nativeOutbox()).toHaveLength(4);
    expect(s.calls.enrich).toBe(0);
    expect(s.repo.tv.origins(s.instance, 100)[0]!.source).not.toHaveProperty("episodeLimit");
  } finally { await s.close(); }
});

test("intentionally evicted origins accept new approved membership without restoring presence or enqueueing acquisition", async () => {
  const s = await setup();
  try {
    await s.sync();
    s.setCatalog(beforeSecondEpisode());
    s.records.set(101, sourceRequest(101));
    await s.sync();
    const origin = s.repo.tv.origins(s.instance, 101)[0]!;
    const targetId = s.repo.tv.requestById(origin.requestId)!.target_id;
    for (const acquisition of s.repo.tv.acquisitions(targetId)) s.repo.tv.finishAcquisition(acquisition.id);
    const key = { namespace: "tv-target", id: String(targetId) };
    s.repo.retention.evict(key, { expectedRevision: s.repo.retention.get(key)!.revision, reason: "Intentionally remove requested TV" });
    s.setCatalog(catalog());
    await s.sync();
    await s.sync();
    expect(s.repo.tv.requestedEpisodes(origin.requestId).map((ep) => ep.key)).toEqual(["tvdb:101", "tvdb:102"]);
    expect(s.repo.retention.get(key)!.desiredPresence).toBe("evicted");
    expect(s.repo.tv.origins(s.instance, 101)[0]!.source).not.toHaveProperty("episodeLimit");
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(1);
    expect(s.nativeOutbox()).toHaveLength(1);
  } finally { await s.close(); }
});

test("TV JSON-RPC and tRPC are admin-only, reject episode-level scope and omit upstream credentials", async () => {
  const s = await setup();
  try {
    await s.sync({ backfillRequestIds: [100] });
    for (const [token, isAdmin] of [["admin", true], ["viewer", false]] as const) {
      const user = s.repo.identity.upsertUser({ provider: "local", providerUserId: token, username: token, isAdmin });
      s.repo.identity.createSession(user.id, hashSessionToken(token), null, "browser");
    }
    const handler = createPodibleFetchHandler(s.repo.db, Date.now(), null);
    type RpcReply = { result?: Record<string, any>; error?: { code: number; message: string } };
    const rpc = async (method: string, params: Record<string, unknown> = {}, token = "admin"): Promise<RpcReply> =>
      (await (await handler(new Request("http://localhost/rpc", { method: "POST",
        headers: { cookie: `podible_session=${token}`, "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: `tv.${method}`, params }),
      }))).json()) as RpcReply;
    const requestId = s.repo.tv.requests()[0]!.id;
    const methods = [
      ["status", {}], ["list", {}], ["get", { requestId }], ["sync", {}],
      ["backfill", { backfillRequestIds: [100] }], ["retry", { requestId }],
    ] as const;
    const jobsBeforeDenials = s.count("jobs");
    for (const [method, params] of methods) {
      expect((await rpc(method, params, "viewer")).error?.code).toBe(-32003);
      expect((await rpc(method, params, "invalid")).error?.code).toBe(-32001);
    }
    expect(s.count("jobs")).toBe(jobsBeforeDenials);
    for (const params of [{ backfillRequestIds: [] }, { backfillRequestIds: [1, 2, 3, 4, 5, 6] },
      ...[null, 0, 1, 50, 51].map((episodeLimit) => ({ backfillRequestIds: [100], episodeLimit })),
      { backfillRequestIds: [100], episodeIds: [1] }, { backfillRequestIds: [100], episodeKeys: ["tvdb:101"] },
      { backfillRequestIds: [100], untrustedUrl: "https://wrong.invalid" }]) {
      expect((await rpc("backfill", params)).error?.code).toBe(-32602);
      expect(tvSyncPayloadSchema.safeParse(params).success).toBe(false);
    }
    expect((await rpc("sync", { episodeLimit: 1 })).error?.code).toBe(-32602);
    expect(s.count("jobs")).toBe(jobsBeforeDenials);
    const status = await rpc("status"), list = await rpc("list"), detail = await rpc("get", { requestId });
    expect(status.result?.configured).toBe(true);
    expect(status.result?.baselineId).toBe(100);
    expect(detail.result?.requestedEpisodes).toBe(2);
    expect(detail.result?.entry.key).toBe("anidb:1001");
    expect(list.result?.items).toHaveLength(1);
    const encoded = JSON.stringify([status, list, detail]);
    for (const secret of ["seerr-fixture-private", "sonarr-fixture-private", "plex-fixture-private", "seerr.invalid", "sonarr.invalid"])
      expect(encoded).not.toContain(secret);
    expect((await rpc("sync")).result?.jobId).toBeGreaterThan(0);
    const backfill = await rpc("backfill", { backfillRequestIds: [100] });
    expect(JSON.parse(s.repo.jobs.getJob(backfill.result!.jobId)!.payload_json!)).toEqual({ backfillRequestIds: [100] });
    const trpc = (token: string) => handler(new Request("http://localhost/api/trpc/tv.list?input=%7B%7D", { headers: { cookie: `podible_session=${token}` } }));
    expect((await trpc("viewer")).status).toBe(403);
    expect((await trpc("admin")).status).toBe(200);
    for (const params of [{ backfillRequestIds: [100], episodeLimit: 1 }, { backfillRequestIds: [100], episodeIds: [1] }]) {
      const beforeInvalid = s.count("jobs");
      const rejected = await handler(new Request("http://localhost/api/trpc/tv.backfill", { method: "POST",
        headers: { cookie: "podible_session=admin", "Content-Type": "application/json" }, body: JSON.stringify(params) }));
      expect(rejected.status).toBe(400);
      expect(s.count("jobs")).toBe(beforeInvalid);
    }
    const crossOrigin = await handler(new Request("http://localhost/api/trpc/tv.sync", { method: "POST",
      headers: { origin: "https://untrusted.invalid", cookie: "podible_session=admin", "Content-Type": "application/json" }, body: "{}" }));
    expect(crossOrigin.status).toBe(403);
  } finally { await s.close(); }
});
