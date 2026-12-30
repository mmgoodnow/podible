import { registerVideo, observeVideo, finishVideo, storeVideo, stageVideo, publishVideo, clearVideo } from "../fixtures/video-state";
import { claimOperation, operationRow } from "../fixtures/operation-row";
import {
  forMovieAdmission, forMovieRequestView, forStateWrite, forBookAdmission,
} from "../fixtures/inputs";
import { rpcContext, rpcToken, type RpcOptions } from "../fixtures/rpc";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { bookTorrent, bookProviders } from "../fixtures/book-providers";
import { admitBookFormats } from "../../src/library/service";
import * as storage from "../../src/library/book-storage";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { silentMp3 } from "../mocks/book-torrent";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { importRouter } from "../../src/rpc/import-router";
import type { AdminWebOps } from "../../src/rpc/admin-web-router";
import { storedTvAttempt, setJob } from "../fixtures/jobs";
import { movieRequestView, queueMovieAcquisition } from "../../src/movies/service";
import { describe, expect, test, spyOn, setSystemTime } from "bun:test";
import { Database } from "bun:sqlite";
import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { initializeApplication } from "../../src/db";
import { testStores, type TestStores } from "../fixtures/stores";
import { adminWebRouter } from "../../src/rpc/admin-web-router";
import { explainFailure } from "../../src/job-outcome";
import type { AdminTransmissionReader } from "../../src/runtime/admin-torrents";
import { flattenRouter } from "../../src/rpc/framework";
import type { JobLifecycle } from "../../src/db/job-status";
import type { PlexServerDevice } from "../../src/plex";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { tvRouter } from "../../src/rpc/tv-router";
import { catalogRouter } from "../../src/rpc/catalog-router";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { tvSeerrMappingKey } from "../../src/tv/sync";
import { seerrInstance } from "../../src/media/seerr";

const NOW = Date.parse("2026-11-04T12:00:00.000Z");
const ownerToken = "private-owner-credential";
const providerKey = "private-provider-key";
const secretUrl = `https://private.invalid/api?apikey=${providerKey}`;
const server = (machineId = "server-a", overrides: Partial<PlexServerDevice> = {}): PlexServerDevice => ({
  machineId, name: `Plex ${machineId}`, product: "Plex Media Server", owned: true, provides: ["server"],
  accessToken: "private-server-credential", sourceTitle: null, ...overrides,
});
async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "admin-web-")));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const lifecycle = new Map<string, JobLifecycle>();
  const user = repo.identity.upsertUser({ provider: "plex", providerUserId: "private-provider-user-id", username: "admin", displayName: "Administrator", isAdmin: true });
  const token = rpcToken(repo, user.id);
  const settings = repo.settings.ensureSettings();
  settings.retention.minimumFreeBytes = 0;
  settings.auth.plex.ownerToken = ownerToken;
  settings.auth.plex.machineId = "server-a";
  settings.prowlarr = { url: "https://private.invalid", apiKey: providerKey };
  settings.libraryRoot = path.join(root, "books");
  settings.movies.managedRoot = path.join(root, "movies");
  settings.tv.managedRoot = path.join(root, "missing-tv-mount");
  await fs.mkdir(settings.libraryRoot);
  repo.settings.updateSettings(settings);
  await prepareVideoStorage(forStateWrite(repo), path.join(settings.movies.managedRoot, "objects"));
  let now = NOW;
  let fetches = 0;
  let fetcher: (input: typeof settings) => Promise<PlexServerDevice[]> = async () => [server(), server("server-b", { owned: false, sourceTitle: "Shared owner" })];
  const router = adminWebRouter;
  const providers: RpcOptions["providers"] = {
    "admin-web": { now: () => now, transmission: null, fetchPlexServers: async input => { fetches++; return fetcher(input); } },
  };
  const ctx = (options: RpcOptions = {}, store = repo) => rpcContext(store, token, { startTime: NOW, providers, ...options });
  const setLifecycle = (jobId: number, patch: Partial<JobLifecycle>) => {
    const key = operationRow(repo.db, jobId)?.id ?? `fixture:${jobId}`;
    const value = { status: "queued" as const, error: null, attempt_count: 0, next_run_at: null, updated_at: new Date(now).toISOString(), ...lifecycle.get(key), ...patch };
    lifecycle.set(key, value);
    setJob(repo.jobs, jobId, value);
  };
  const job = (input: Parameters<TestStores["jobs"]["schedule"]>[0], patch: Partial<JobLifecycle> = {}) => {
    const row = repo.jobs.schedule(input); setLifecycle(row.id, patch); return repo.jobs.getJob(row.id)!;
  };
  const cache = (ageMs = 0, token = ownerToken, devices = [server()]) => repo.settings.setJsonState("plex_server_devices", {
    ownerTokenHash: createHash("sha256").update(token).digest("hex"), fetchedAtMs: now - ageMs, servers: devices,
  });
  return { root, db, repo, settings, user, ctx, router, providers, job, setLifecycle, cache, lifecycle,
    fetches: () => fetches, setFetcher: (next: typeof fetcher) => { fetcher = next; }, setNow: (value: number) => { now = value; },
    async [Symbol.asyncDispose]() { db.close(); await fs.rm(root, { recursive: true, force: true }); },
  };
}
type Fixture = Awaited<ReturnType<typeof fixture>>;
async function activeAudio(f: Fixture, bookId: number) {
  const client = new MockBookTorrentClient(path.join(f.settings.libraryRoot, ".podible", "downloads"));
  const bytes = silentMp3();
  const {title,author} = f.repo.catalog.getBook(bookId)!;
  const part = bookTorrent(title+" "+author+" Audiobook MP3", title+" "+author+".mp3", bytes);
  const io = bookProviders(client,()=>[part]);
  using ports = io.ports();
  f.repo.catalog.recordRequest(bookId,f.user.id);
  const {acquisitionId} = admitBookFormats(forBookAdmission(f.repo),bookId,["audio"]);
  const tick = operationDispatcher({db:f.db,getSettings:()=>f.settings});
  expect(await tick()).toBe(true);
  expect(client.adds).toEqual([part.infoHash]);
  return {jobId:f.repo.jobs.acquisitionReceipt(acquisitionId!), client, bytes, hash:part.infoHash, io};
}
function movieAcquisition(f: Fixture, n: number, status: JobLifecycle["status"] = "running") {
  const requested = f.repo.movies.request(f.user.id, { tmdbId: n, title: `Movie ${n}`, originalTitle: `Movie ${n}`, year: 2024,
    overview: "", originalLanguage: "en", imdbId: null, posterUrl: null }, defaultVideoQualityPolicy);
  const { acquisition } = queueMovieAcquisition(forMovieAdmission(f.repo), requested.targetId, "initial");
  f.setLifecycle(f.repo.jobs.acquisitionReceipt("movie:" + acquisition.id), { status });
  return { ...requested, acquisition };
}

function downloadingMovie(f: Fixture, n: number) {
  const movie = movieAcquisition(f, n);
  f.repo.movies.event(movie.targetId, movie.acquisition.id, "downloading:" + n, "downloading", "Downloading");
  return movie;
}

const privateClientId = "transmission:11111111-1111-4111-8111-111111111111";
async function managedSource(f: Fixture, acquisitionId: number, media: "movie" | "tv", hash: string, relativePath: string, clientId = privateClientId) {
  const location = { rootId: media === "movie" ? "movies" : "tv", relativePath };
  const directory = path.join(media === "movie" ? f.settings.movies.managedRoot : f.settings.tv.managedRoot, "downloads", relativePath);
  await fs.mkdir(directory, { recursive: true });
  const repo = media === "movie" ? f.repo.movies : f.repo.tv;
  const ref = { clientId, nativeId: hash };
  const id = registerVideo(repo, acquisitionId, ref, location, `offer:${hash}`);
  observeVideo(repo, id, { ref, location, state: "downloading", complete: false, bytesDone: 0, sizeBytes: 100,
    downloadBytesPerSecond: 0, message: `Torrent engine reported a tracker or storage error ${secretUrl}`, observedAt: new Date(NOW - 600_000).toISOString() });
  return { id, directory, hash, location };
}
function liveTorrent(hashString: string, downloadDir: string, overrides: Record<string, unknown> = {}) {
  return { hashString, downloadDir, labels: ["Podible Movies"], status: 4, leftUntilDone: 60, sizeWhenDone: 100,
    rateDownload: 5, error: 0, errorString: "", ...overrides };
}
function liveInventory(f: Fixture, rows: unknown[], clientId = privateClientId) {
  const calls: { method: string; args: Record<string, unknown> }[] = [];
  const reader: AdminTransmissionReader = { clientId, rpc: { call: async (method, args = {}) => {
    calls.push({ method, args });
    return { torrents: rows };
  } } };
  const read = () => f.ctx({ providers: { "admin-web": { now: () => NOW, transmission: reader } } })
    .execute(adminWebRouter.routes.ops, {});
  return { calls, read };
}

describe("admin web authorization and metadata", () => {
  test("only scoped methods exist; every method rejects missing/non-admin sessions before effects", async () => {
    await using f = await fixture();
    expect(Object.keys(f.router.routes)).toEqual(["migrationPlan", "migrationPreview", "migrationRehearsal", "prepareMigrationRehearsal",
      "advanceMigrationRehearsal", "importReview", "importInventory", "confirmImport", "users", "plexServers", "selectPlexServer", "ops", "retryCopyDispatch", "refresh"]);
    const reader = rpcToken(f.repo, "reader");
    for (const [name, method] of Object.entries(flattenRouter(f.router))) {
      const input = name === "selectPlexServer" ? { machineId: "server-a" } : {};
      await expect(rpcContext(f.repo, undefined, { providers: f.providers }).execute(method, input)).rejects.toMatchObject({ code: -32001 });
      await expect(rpcContext(f.repo, reader, { providers: f.providers }).execute(method, input)).rejects.toMatchObject({ code: -32003 });
    }
    expect(f.fetches()).toBe(0);
    expect(f.router.routes.users.readOnly).toBe(true);
    expect(f.router.routes.migrationPlan.readOnly).toBe(true);
    expect(f.router.routes.plexServers.readOnly).toBe(true);
    expect(f.router.routes.ops.readOnly).toBe(true);
    expect(f.router.routes.refresh.readOnly).toBe(false);
    expect(f.router.routes.selectPlexServer.readOnly).toBe(false);
    await expect(f.ctx().execute(f.router.routes.ops, { table: "users" })).rejects.toMatchObject({ code: -32602 });
    await expect(f.ctx().execute(f.router.routes.refresh, { type: "acquire", maxAttempts: 999 })).rejects.toMatchObject({ code: -32602 });
  });

  test("users returns explicit metadata only, with no account IDs, sessions, settings, or writes", async () => {
    await using f = await fixture();
    const before = f.db.query("SELECT total_changes() AS n").get();
    const result = await f.ctx().execute(f.router.routes.users, {});
    expect(result.users).toHaveLength(1);
    expect(result.users[0]).toMatchObject({ id: f.user.id, provider: "plex", username: "admin", displayName: "Administrator", isAdmin: true });
    expect(Object.keys(result.users[0]!).sort()).toEqual(["createdAt", "displayName", "id", "isAdmin", "provider", "updatedAt", "username"]);
    expect(JSON.stringify(result)).not.toMatch(/private-|token|credential|session|provider_user_id/);
    expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  });
});

describe("Plex discovery and exact selection", () => {
  test("current owner cache is reused, strips old cached access tokens, and preserves selected server", async () => {
    await using f = await fixture();
    f.cache();
    const result = await f.ctx().execute(f.router.routes.plexServers, {});
    expect(result).toMatchObject({ ownerTokenConfigured: true, ownerTokenExpired: null, selectedMachineId: "server-a", source: "cache", error: null });
    expect(result.servers[0]).toEqual({ machineId: "server-a", name: "Plex server-a", product: "Plex Media Server", owned: true, sourceTitle: null });
    expect(f.fetches()).toBe(0);
    expect(JSON.stringify(result)).not.toMatch(/private-|accessToken|ownerTokenHash/);
  });

  test("fresh discovery uses existing owner settings, filters client devices, and stores metadata only", async () => {
    await using f = await fixture();
    f.setFetcher(async (settings) => {
      expect(settings.auth.plex.ownerToken).toBe(ownerToken);
      return [server(), server("client", { provides: ["player"] }), server("server-b", { name: `Name ${secretUrl}`, sourceTitle: ownerToken })];
    });
    const result = await f.ctx().execute(f.router.routes.plexServers, {});
    expect(result.source).toBe("fresh");
    expect(result.servers).toHaveLength(2);
    expect(result.selectedMachineId).toBe("server-a");
    expect(JSON.stringify(result)).not.toContain(providerKey);
    expect(JSON.stringify(result)).not.toContain(ownerToken);
    expect(JSON.stringify(result)).not.toContain("https://");
    const cached = JSON.stringify(f.repo.settings.getJsonState("plex_server_devices"));
    expect(cached).not.toContain("private-server-credential");
    expect(cached).not.toContain("accessToken");
  });

  test("failed discovery labels stale cache and never reuses another owner identity's cache", async () => {
    await using f = await fixture();
    f.cache(6 * 60_000);
    f.setFetcher(async () => { throw new Error(`HTTP 503 ${secretUrl} ${ownerToken}`); });
    let result = await f.ctx().execute(f.router.routes.plexServers, {});
    expect(result.source).toBe("stale-cache");
    expect(result.error).toContain("discovery failed");
    expect(result.servers).toHaveLength(1);
    const settings = f.repo.settings.ensureSettings(); settings.auth.plex.ownerToken = "rotated-owner"; f.repo.settings.updateSettings(settings);
    result = await f.ctx().execute(f.router.routes.plexServers, {});
    expect(result.source).toBe("unavailable");
    expect(result.servers).toEqual([]);
    expect(JSON.stringify(result)).not.toContain(providerKey);
    expect(JSON.stringify(result)).not.toContain("private.invalid");
  });

  test("absent token performs no lookup; token expiry is metadata, not an exposed credential", async () => {
    await using f = await fixture();
    let settings = f.repo.settings.ensureSettings(); settings.auth.plex.ownerToken = ""; f.repo.settings.updateSettings(settings);
    expect(await f.ctx().execute(f.router.routes.plexServers, {})).toMatchObject({ source: "not-configured", ownerTokenConfigured: false, ownerTokenExpired: null });
    expect(f.fetches()).toBe(0);
    settings = f.repo.settings.ensureSettings();
    settings.auth.plex.ownerToken = `e30.${Buffer.from(JSON.stringify({ exp: 1 })).toString("base64url")}.signature`;
    f.repo.settings.updateSettings(settings);
    expect((await f.ctx().execute(f.router.routes.plexServers, {})).ownerTokenExpired).toBe(true);
  });

  test("selection validates fresh exact server IDs, not arbitrary or cache-only IDs", async () => {
    await using f = await fixture();
    f.cache(0, ownerToken, [server("cache-only")]);
    f.setFetcher(async () => [server(), server("client-only", { provides: ["player"] })]);
    for (const machineId of ["cache-only", "client-only", "unknown", "server-a ", secretUrl])
      await expect(f.ctx().execute(f.router.routes.selectPlexServer, { machineId })).rejects.toMatchObject({ code: -32602 });
    expect(f.repo.settings.ensureSettings().auth.plex.machineId).toBe("server-a");
    await expect(f.ctx().execute(f.router.routes.selectPlexServer, { machineId: "server-a", settings: {} })).rejects.toMatchObject({ code: -32602 });
    f.setFetcher(async () => [server(), server()]);
    await expect(f.ctx().execute(f.router.routes.selectPlexServer, { machineId: "server-a" })).rejects.toMatchObject({ code: -32602 });
  });

  test("selection preserves unrelated concurrent settings edits and returns only selected ID", async () => {
    await using f = await fixture();
    f.setFetcher(async () => {
      const current = f.repo.settings.ensureSettings(); current.feed.title = "Concurrent title";
      current.movies.plexToken = "shared-movie-plex-credential"; f.repo.settings.updateSettings(current);
      return [server("server-b", { owned: false, sourceTitle: "Shared account" })];
    });
    expect(await f.ctx().execute(f.router.routes.selectPlexServer, { machineId: "server-b" })).toEqual({ selectedMachineId: "server-b" });
    const settings = f.repo.settings.ensureSettings();
    expect(settings.feed.title).toBe("Concurrent title");
    expect(settings.movies.plexToken).toBe("shared-movie-plex-credential");
    expect(settings.auth.plex.ownerToken).toBe(ownerToken);
    expect(settings.prowlarr).toEqual(f.settings.prowlarr);
    expect(settings.auth.plex.machineId).toBe("server-b");
  });

  test("owner rotation and a failed atomic cache write cannot commit a stale or partial selection", async () => {
    await using f = await fixture();
    f.setFetcher(async () => {
      const settings = f.repo.settings.ensureSettings(); settings.auth.plex.ownerToken = "rotated-owner"; f.repo.settings.updateSettings(settings);
      return [server("server-b")];
    });
    await expect(f.ctx().execute(f.router.routes.selectPlexServer, { machineId: "server-b" })).rejects.toMatchObject({ code: -32000 });
    expect(f.repo.settings.ensureSettings().auth.plex.machineId).toBe("server-a");
    expect(f.repo.settings.getJsonState("plex_server_devices")).toBeNull();
    f.setFetcher(async () => [server("server-b")]);
    f.db.exec(`CREATE TRIGGER block_plex_cache BEFORE INSERT ON app_state WHEN NEW.key='plex_server_devices'
      BEGIN SELECT RAISE(ABORT, 'cache unavailable'); END`);
    await expect(f.ctx().execute(f.router.routes.selectPlexServer, { machineId: "server-b" })).rejects.toThrow("cache unavailable");
    expect(f.repo.settings.ensureSettings().auth.plex.machineId).toBe("server-a");
  });
});

describe("operational facts from the execution authority", () => {
  test("deferred TV season disagreement stays visible by show even after a healthy sync", async () => {
    await using f = await fixture();
    const settings = f.repo.settings.ensureSettings(); settings.movies.seerr.url = "http://seerr:5055"; f.repo.settings.updateSettings(settings);
    const key = tvSeerrMappingKey(seerrInstance(settings.movies.seerr.url));
    f.repo.settings.setJsonState(key, [{ requestId: 734, title: "Tom and Jerry", tmdbId: 340782, tvdbId: 72860,
      approvedSeasons: [1, 2, 3], catalogSeasons: [0, 1940, 1950, 1960], reason: `Internal evidence ${secretUrl}`,
      firstSeenAt: new Date(NOW).toISOString(), lastAttemptAt: new Date(NOW).toISOString() }]);
    f.job({ type: "tv_sync" }, { status: "succeeded" });
    const before = f.db.query("SELECT total_changes() AS n").get();
    const result = await f.ctx().execute(f.router.routes.ops, {});
    const issue = result.incidents.find(item => item.title === "Tom and Jerry");
    expect(issue).toMatchObject({ code: "tv-season-mapping", jobId: null, href: "/tv/340782", recovery: "unknown" });
    expect(issue!.detail).toContain("1940, 1950, 1960");
    expect(issue!.detail).toContain("Other requests can continue");
    expect(JSON.stringify(result)).not.toContain(secretUrl);
    expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
    f.repo.settings.setJsonState(key, []);
    expect((await f.ctx().execute(f.router.routes.ops, {})).incidents.some(item => item.code === "tv-season-mapping")).toBe(false);
  });
  test("TV sync season-numbering failures explain the cause without exposing raw diagnostics", async () => {
    await using f = await fixture();
    const job = f.job({ type: "tv_sync" }, { status: "failed",
      error: `Seerr request 734 has no explicitly mapped episodes in its approved seasons ${secretUrl} ${ownerToken}` });
    const before = f.db.query("SELECT total_changes() AS n").get();
    const result = await f.ctx().execute(f.router.routes.ops, { includeJobs: true });
    expect(result.incidents).toContainEqual(expect.objectContaining({ jobId: job.id, title: "TV request sync",
      code: "tv-season-mapping", detail: expect.stringContaining("do not match Sonarr's episode numbering"), recovery: "manual-retry" }));
    expect(result.incidents.find(item => item.jobId === job.id)!.detail).toContain("Existing downloads and Plex content are unchanged");
    expect(result.diagnostics.recentJobs.find(item => item.id === job.id)?.error?.code).toBe("tv-season-mapping");
    expect(JSON.stringify(result)).not.toContain(secretUrl);
    expect(JSON.stringify(result)).not.toContain(ownerToken);
    // Storage capacity can coincidentally contain these digits; inspect diagnostic text, not unrelated counters.
    expect(JSON.stringify({ incidents: result.incidents, diagnostics: result.diagnostics })).not.toContain("734");
    expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  });

  test("only the current TV sync failure is actionable and a newer successful sync clears it", async () => {
    await using f = await fixture();
    const error = "Seerr request 734 has no explicitly mapped episodes in its approved seasons";
    const historical = f.job({ type: "tv_sync" }, { status: "failed", error });
    const latest = f.job({ type: "tv_sync" }, { status: "failed", error });
    let result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.incidents.filter(item => item.code === "tv-season-mapping").map(item => item.jobId)).toEqual([latest.id]);
    expect(result.incidents.some(item => item.jobId === historical.id)).toBe(false);
    f.job({ type: "tv_sync" }, { status: "succeeded" });
    result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.incidents.some(item => item.code === "tv-season-mapping")).toBe(false);
  });

  test("Ops leads real active work and failures without treating saved torrent observations as current downloads", async () => {
    await using f = await fixture();
    const book = f.repo.catalog.createBook({ title: "Book in flight", author: "Writer" });
    const wake = new Date(NOW + 60_000).toISOString();
    const download = await activeAudio(f, book.id);
    const failed = f.job({ type: "local_files", bookId: book.id }, { status: "failed", error: `bad import ${secretUrl}`, attempt_count: 2 });
    const retry = f.job({ type: "metadata_hydration" }, { status: "queued", next_run_at: wake, error: `HTTP 503 ${secretUrl}`, attempt_count: 1 });
    const movie = downloadingMovie(f, 101);
    const torrentId = registerVideo(f.repo.movies, movie.acquisition.id, { clientId: "private-client", nativeId: "a".repeat(40) }, { rootId: "movies", relativePath: "owned" }, "offer");
    observeVideo(f.repo.movies, torrentId, { ref: { clientId: "private-client", nativeId: "a".repeat(40) }, location: { rootId: "movies", relativePath: "owned" },
      state: "downloading", complete: false, bytesDone: 40, sizeBytes: 100, downloadBytesPerSecond: 5, message: secretUrl, observedAt: new Date(NOW).toISOString() });
    f.repo.releaseInbox.ensureFeed("feed", `Provider ${secretUrl}`, "movie", new Date(NOW).toISOString());
    f.repo.releaseInbox.fail("feed", { provider: "Provider", kind: "unavailable", status: 429, retryAt: NOW + 120_000, message: `HTTP 429 ${secretUrl}` }, new Date(NOW).toISOString());
    const before = f.db.query("SELECT total_changes() AS n").get();
    const result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.activeAcquisitions.map((item) => item.title)).toContain("Book in flight");
    expect(result.activeAcquisitions.map((item) => item.media)).toContain("movie");
    expect(result.downloads.find((item) => item.job.id === download.jobId)).toMatchObject({ telemetry: "unknown", bytesDone: null });
    expect(result.downloads.find((item) => item.media === "movie")).toBeUndefined();
    expect(result.diagnostics.warnings.join(" ")).toContain("recorded observations are not counted");
    expect(result.incidents.find((item) => item.jobId === failed.id)).toMatchObject({ recovery: "manual-retry", nextWakeAt: null });
    expect(result.incidents.find((item) => item.jobId === retry.id)).toMatchObject({ code: "provider-unavailable", recovery: "automatic-retry", nextWakeAt: wake });
    expect(result.feeds[0]).toMatchObject({ state: "cooldown", retryAt: new Date(NOW + 120_000).toISOString(), nextPollAt: null });
    expect(result.summary.nextWakeAt).toBe(wake);
    expect(result.diagnostics.recentJobs).toEqual([]);
    expect(JSON.stringify(result)).not.toContain(providerKey);
    expect(JSON.stringify(result)).not.toContain("https://");
    expect(JSON.stringify(result)).not.toContain("payload_json");
    expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
    expect(f.db.query("SELECT name FROM sqlite_schema WHERE name='jobs'").all()).toEqual([]);
  });

  test("a completed transfer shows as importing, not a second download", async () => {
    await using f = await fixture();
    const book = f.repo.catalog.createBook({ title: "In progress", author: "Writer" });
    const { jobId, client, bytes, hash, io } = await activeAudio(f, book.id);
    const record = client.records.get(hash)!;
    const filename = record.files[0]!.path;
    await fs.mkdir(path.dirname(filename), { recursive: true });
    await fs.writeFile(filename, bytes);
    Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: bytes.length });
    const run = operationRow(f.repo.db, jobId)!.id;
    const views: AdminWebOps[] = [];
    using ports = io.ports();
    const adopt = storage.adoptBookContent;
    using observe = spyOn(storage,"adoptBookContent").mockImplementation(async (...args) => {
      views.push(await f.ctx({ bookTorrentClient: client }).execute(f.router.routes.ops, {}));
      return adopt(...args);
    });
    const tick = operationDispatcher({ db: f.repo.db, getSettings: () => f.settings });
    setSystemTime(f.repo.operations.get(run)!.due_ms+1);
    try { await tick(); } finally { setSystemTime(); }
    expect(views.length).toBeGreaterThan(0);
    for (const result of views) {
      expect(result.downloads.some(row => row.job.id === jobId)).toBe(false);
      expect(result.activeAcquisitions.find(row => row.job.id === jobId)?.stage).toStartWith("Importing");
    }
  });

  test("a mismatched operation cannot claim a movie or its live download in Activity", async () => {
    await using f = await fixture();
    const { acquisition } = downloadingMovie(f, 209);
    const receipt = f.repo.jobs.acquisitionReceipt("movie:" + acquisition.id);
    await managedSource(f, acquisition.id, "movie", "9".repeat(40), "movie-209");
    const reads = f.repo.activityReads;
    expect(reads.movieAcquisitions([receipt])).toMatchObject([{ job_id: receipt, id: acquisition.id }]);
    expect(reads.acquisitionTorrents("movie", [receipt])).toMatchObject([{ job_id: receipt }]);
    expect(f.db.run("UPDATE operations SET input_json=json_set(input_json,'$.acquisitionId',?) WHERE receipt=?",
      ["tv:" + acquisition.id, receipt]).changes).toBe(1);
    expect(reads.movieAcquisitions([receipt])).toEqual([]);
    expect(reads.acquisitionTorrents("movie", [receipt])).toEqual([]);
  });

  test("a second request does not reset the shared movie download", async () => {
    await using f = await fixture();
    const first = movieAcquisition(f, 208, "running");
    f.repo.movies.event(first.targetId, first.acquisition.id, "downloading", "downloading", "Downloading");
    const second = f.repo.identity.upsertUser({ provider: "local", providerUserId: "other", username: "other", isAdmin: false });
    const request = f.repo.movies.request(second.id, f.repo.movies.movie(first.movieId)!, defaultVideoQualityPolicy);
    expect(request.targetId).toBe(first.targetId);
    for (const id of [first.requestId, request.requestId])
      expect(movieRequestView(forMovieRequestView(f.repo), id)).toMatchObject({ state: "running", stage: "downloading" });
    expect((await f.ctx().execute(f.router.routes.ops, {})).activeAcquisitions[0]?.stage).toBe("downloading");
  });

  test("a missing selection cannot hide a capacity block in the library or inflate Activity waits", async () => {
    await using f = await fixture();
    const blocked = movieAcquisition(f, 207, "succeeded");
    f.repo.movies.decision(blocked.acquisition.id, { selection: { offerKey: null } });
    f.repo.movies.event(blocked.targetId, blocked.acquisition.id, "capacity", "blocked", "Not enough space");
    finishVideo(f.repo.movies, blocked.acquisition.id);
    expect(movieRequestView(forMovieRequestView(f.repo), blocked.requestId)).toMatchObject({ state: "blocked", stage: "blocked", download: null });
    expect((await f.ctx().execute(f.router.routes.ops, {})).summary.waiting).toBe(0);
  });

  test("available movies, completed no-match waits, withdrawals and superseded failures are not incidents", async () => {
    await using f = await fixture();
    const waiting = movieAcquisition(f, 201, "succeeded");
    finishVideo(f.repo.movies, waiting.acquisition.id);
    f.repo.movies.event(waiting.targetId, waiting.acquisition.id, "waiting", "waiting", "No matching release; waiting for RSS");
    const available = movieAcquisition(f, 202, "failed");
    f.setLifecycle(f.repo.jobs.acquisitionReceipt("movie:" + available.acquisition.id), { status: "failed", error: "Publication retry failed" });
    const version = storeVideo(f.repo.movies, available.acquisition.id, { identityVerified: true, cut: "theatrical", source: "web", width: 1920,
      height: 1080, videoCodec: "h264", dynamicRange: "sdr", audioLanguages: ["en"], proper: false },
    [{ id: randomUUID(), relativePath: "files/available.mkv", sizeBytes: 10, probe: {} }]);
    publishFixtureMovie(f.repo.movies, available.targetId, version, 0);
    const withdrawn = movieAcquisition(f, 203, "failed");
    f.setLifecycle(f.repo.jobs.acquisitionReceipt("movie:" + withdrawn.acquisition.id), { status: "failed", error: "old failure" });
    f.repo.movies.withdrawRequest(withdrawn.requestId);
    const superseded = f.job({ type: "full_library_refresh" }, { status: "failed", error: "old refresh failure" });
    f.job({ type: "full_library_refresh" }, { status: "succeeded" });
    const result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.summary.waiting).toBe(1);
    expect(result.incidents).toEqual([]);
    expect(result.activeAcquisitions).toEqual([]);
    expect(result.diagnostics.recentJobs).toEqual([]);
    expect(result.incidents.some((incident) => incident.jobId === superseded.id)).toBe(false);
  });

  test("only live owned tracker errors are actionable and recovery follows execution rather than inventing manual retry", async () => {
    await using f = await fixture();
    const movie = downloadingMovie(f, 401);
    const source = await managedSource(f, movie.acquisition.id, "movie", "d".repeat(40), "owned");
    const rows = [liveTorrent(source.hash, source.directory, { error: 1, errorString: `Tracker rejected: Your client version is not whitelisted. ${secretUrl}` })];
    const inventory = liveInventory(f, rows);
    let result = await inventory.read();
    expect(result.downloads[0]!.problem).toMatchObject({ code: "tracker-client-not-allowed" });
    expect(result.downloads[0]!.telemetry).toBe("live");
    expect(result.incidents[0]!.detail).toContain("allowed client/version list");
    expect(result.incidents[0]!.recovery).toBe("running");
    expect(JSON.stringify(result)).not.toContain(providerKey);
    rows[0]!.errorString = "Torrent engine reported a tracker or storage error";
    result = await inventory.read();
    expect(result.downloads[0]!.problem).toMatchObject({ code: "torrent-tracker-or-storage" });
    expect(result.downloads[0]!.problem!.message).toContain("Exact cause is unknown");
    expect(result.downloads[0]!.problem!.message).toContain("private managed client currently reports");
    expect(f.fetches()).toBe(0);
  });

  test("Activity follows the same selected transfer as the movie page, never an earlier attempt", async () => {
    await using f = await fixture();
    const movie = downloadingMovie(f, 405);
    const selected = await managedSource(f, movie.acquisition.id, "movie", "1".repeat(40), "selected");
    const old = await managedSource(f, movie.acquisition.id, "movie", "2".repeat(40), "old");
    observeVideo(f.repo.movies, selected.id, {
      ref: { clientId: privateClientId, nativeId: selected.hash }, location: selected.location,
      state: "downloading", complete: false, bytesDone: 40, sizeBytes: 100,
      downloadBytesPerSecond: 5, message: null, observedAt: new Date(NOW).toISOString(),
    });
    f.repo.movies.decision(movie.acquisition.id, { transfer: { downloadId: selected.id } });
    const inventory = liveInventory(f, [
      liveTorrent(old.hash, old.directory, { error: 1, errorString: "tracker error" }),
      liveTorrent(selected.hash, selected.directory),
    ]);
    expect(movieRequestView(forMovieRequestView(f.repo), movie.requestId).download?.bytesDone).toBe(40);
    const result = await inventory.read();
    expect(inventory.calls[0]?.args.ids).toEqual([selected.hash]);
    expect(result.downloads.map(row => row.torrentId)).toEqual([selected.id]);
    expect(result.incidents).toEqual([]);
    f.repo.movies.decision(movie.acquisition.id, { transfer: { downloadId: 999999 } });
    expect(movieRequestView(forMovieRequestView(f.repo), movie.requestId).download).toBeNull();
    expect((await inventory.read()).downloads).toEqual([]);
    expect(inventory.calls).toHaveLength(1);
  });

  test("retained stopped sources cannot create an active download or manual-retry incident while a fallback is downloading", async () => {
    await using f = await fixture();
    const movie = downloadingMovie(f, 402);
    // The healthy fallback deliberately has the lower row ID and appears last in RPC order.
    const fallback = await managedSource(f, movie.acquisition.id, "movie", "9".repeat(40), "fallback");
    const retained = await managedSource(f, movie.acquisition.id, "movie", "1".repeat(40), "retained");
    const inventory = liveInventory(f, [
      liveTorrent(retained.hash, retained.directory, { status: 0, error: 0, errorString: `Old tracker rejection ${secretUrl}`, rateDownload: 0 }),
      liveTorrent(fallback.hash, fallback.directory, { leftUntilDone: 2 * 1024 ** 3, sizeWhenDone: 4 * 1024 ** 3,
        rateDownload: 2 * 1024 ** 2, errorString: "Stale error string with cleared error code" }),
    ]);
    const before = f.db.serialize();
    const result = await inventory.read();
    expect(result.downloads).toHaveLength(1);
    expect(result.downloads[0]).toMatchObject({ key: `movie:${movie.acquisition.id}:torrent:${fallback.id}`, telemetry: "live",
      bytesDone: 2 * 1024 ** 3, sizeBytes: 4 * 1024 ** 3, bytesPerSecond: 2 * 1024 ** 2, observedAt: new Date(NOW).toISOString(), problem: null });
    expect(result.summary.downloads).toBe(1);
    expect(result.incidents).toEqual([]);
    expect(result.activeAcquisitions[0]!.job.recovery).toBe("running");
    expect(inventory.calls).toHaveLength(1);
    expect(inventory.calls[0]!.method).toBe("torrent-get");
    expect(new Set(inventory.calls[0]!.args.ids as string[])).toEqual(new Set([retained.hash, fallback.hash]));
    expect(f.db.serialize()).toEqual(before);
    expect(JSON.stringify(result)).not.toContain(providerKey);
    expect(JSON.stringify(result)).not.toContain(retained.directory);
    expect(JSON.stringify(result)).not.toContain(privateClientId);
  });

  test("missing private identity and unavailable RPC leave historical activity and errors unverified, not actionable", async () => {
    await using f = await fixture();
    const movie = downloadingMovie(f, 403);
    await managedSource(f, movie.acquisition.id, "movie", "c".repeat(40), "unavailable");
    let calls = 0;
    const unavailable: AdminTransmissionReader = { clientId: privateClientId, rpc: { call: async () => {
      calls++; throw new Error(`HTTP 503 ${secretUrl} private-transmission-password`);
    } } };
    for (const transmission of [null, unavailable]) {
      const before = f.db.serialize();
      const result = await f.ctx({ providers: { "admin-web": { now: () => NOW, transmission } } })
        .execute(adminWebRouter.routes.ops, {});
      expect(result.downloads).toEqual([]);
      expect(result.incidents).toEqual([]);
      expect(result.activeAcquisitions).toHaveLength(1);
      expect(result.diagnostics.warnings.join(" ")).toContain("Current managed torrent activity could not be verified");
      expect(f.db.serialize()).toEqual(before);
      expect(JSON.stringify(result)).not.toMatch(/private-transmission-password|private-provider-key|https:\/\//);
    }
    expect(calls).toBe(1);
  });

  test("foreign clients, hashes, labels, roots, layouts and ambiguous or symlinked bindings fail closed", async () => {
    for (const failure of ["client", "hash", "label", "root", "traversal", "directory", "duplicate", "symlink"] as const) {
      await using f = await fixture();
      const movie = downloadingMovie(f, 404);
      const source = await managedSource(f, movie.acquisition.id, "movie", "d".repeat(40), "guarded",
        failure === "client" ? "transmission:22222222-2222-4222-8222-222222222222" : privateClientId);
      const rows = [liveTorrent(source.hash, source.directory, { error: 1, errorString: `Do not expose ${secretUrl}` })];
      if (failure === "hash") rows[0]!.hashString = "e".repeat(40);
      if (failure === "label") rows[0]!.labels = ["Podible TV"];
      if (failure === "directory") rows[0]!.downloadDir = path.join(f.settings.movies.managedRoot, "downloads", "another");
      if (failure === "duplicate") rows.push({ ...rows[0]! });
      if (failure === "root" || failure === "traversal")
        f.db.query("UPDATE lifecycle_transfers SET location_json=? WHERE registration_id=?")
          .run(JSON.stringify(failure === "root" ? { rootId: "tv", relativePath: "guarded" } : { rootId: "movies", relativePath: "../guarded" }), source.id);
      if (failure === "symlink") {
        await fs.rename(source.directory, `${source.directory}-real`);
        await fs.symlink(`${source.directory}-real`, source.directory);
      }
      const inventory = liveInventory(f, rows);
      const before = f.db.serialize();
      const result = await inventory.read();
      expect(result.downloads).toEqual([]);
      expect(result.incidents).toEqual([]);
      expect(result.diagnostics.warnings.join(" ")).toContain("could not be verified");
      expect(JSON.stringify(result)).not.toContain(providerKey);
      expect(f.db.serialize()).toEqual(before);
      expect(inventory.calls.every((call) => call.method === "torrent-get")).toBe(true);
    }
  });

  test("live inventory stops at its global binding budget without choosing a newest source or issuing unbounded reads", async () => {
    await using f = await fixture();
    const movie = downloadingMovie(f, 405);
    for (let n = 0; n < 101; n++) registerVideo(f.repo.movies, movie.acquisition.id,
      { clientId: privateClientId, nativeId: n.toString(16).padStart(40, "0") }, { rootId: "movies", relativePath: `source-${n}` }, `offer-${n}`);
    const inventory = liveInventory(f, []);
    const result = await inventory.read();
    expect(inventory.calls).toEqual([]);
    expect(result.downloads).toEqual([]);
    expect(result.incidents).toEqual([]);
    expect(result.diagnostics.truncated).toBe(true);
    expect(result.diagnostics.warnings.join(" ")).toContain("bounded read budget");
  });

  test("TV future episodes remain informational while real TV acquisitions/downloads are visible", async () => {
    await using f = await fixture();
    const rows: ReturnType<typeof liveTorrent>[] = [];
    let currentEntryId = 0;
    for (const [n, date] of [[301, "2020-01-01"], [302, "2099-01-01"]] as const) {
      const request = f.repo.tv.request(f.user.id, { key: `tvdb:${n}`, tvdbId: n, tmdbId: null, title: `Series ${n}`, aliases: [], year: 2020, anime: false,
        episodes: [{ key: `tvdb:${n}01`, title: "Episode", airDate: date, runtimeMinutes: 30,
          numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: null }] }], relations: [] }, {}, [`tvdb:${n}01`]);
      const { acquisition } = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial" }).primary!);
      f.setLifecycle(f.repo.jobs.acquisitionReceipt("tv:" + acquisition.id), { status: n === 301 ? "running" : "succeeded" });
      if (n === 301) currentEntryId = request.entryId;
      if (n === 302) finishVideo(f.repo.tv, acquisition.id);
      else {
        const source = await managedSource(f, acquisition.id, "tv", "b".repeat(40), "owned");
        rows.push(liveTorrent(source.hash, source.directory, { labels: ["Podible TV"] }));
      }
    }
    const result = await liveInventory(f, rows).read();
    expect(result.summary.waiting).toBe(1);
    expect(result.activeAcquisitions.find((item) => item.media === "tv")).toMatchObject({ title: "Series 301", href: `/tv/library/${currentEntryId}` });
    expect(result.downloads.find((item) => item.media === "tv")).toMatchObject({ telemetry: "live", bytesDone: 40, problem: null });
    expect(result.incidents).toEqual([]);
  });

  test("parallel TV batches retain their own stage, season scope and torrent observations despite later sibling events", async () => {
    await using f = await fixture();
    const input = fixtureTvEntry();
    input.episodes = [1, 2, 3].map(season => ({ ...input.episodes[0]!, key: `tvdb:${30100 + season}`,
      numbering: [{ scheme: "tvdb:aired", season, episode: 1, absolute: null }] }));
    const request = f.repo.tv.request(f.user.id, input, {}, input.episodes.map(ep => ep.key));
    const members = f.repo.tv.requestedEpisodes(request.requestId);
    const batches = members.map(ep => {
      const { acquisition } = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", episodes: [ep.id] }).primary!);
      f.setLifecycle(f.repo.jobs.acquisitionReceipt("tv:" + acquisition.id), { status: "queued", next_run_at: new Date(NOW + 30000).toISOString() });
      return acquisition;
    });
    f.repo.tv.event(request.targetId, batches[0]!.id, "parallel:downloading", "downloading", "Downloading selected release");
    f.repo.tv.event(request.targetId, batches[1]!.id, "parallel:publishing", "publishing", "Publishing completed files");
    f.repo.tv.event(request.targetId, batches[2]!.id, "parallel:blocked", "blocked", "No suitable match");
    const source = await managedSource(f, batches[0]!.id, "tv", "e".repeat(40), "parallel");
    const result = await liveInventory(f, [liveTorrent(source.hash, source.directory, { labels: ["Podible TV"] })]).read();
    expect(result.activeAcquisitions.find(w => w.job.id === f.repo.jobs.acquisitionReceipt("tv:" + batches[0]!.id))).toMatchObject({ stage: "downloading", scope: "Season 1 · 1 episode", job: { recovery: "scheduled-wake" } });
    expect(result.activeAcquisitions.find(w => w.job.id === f.repo.jobs.acquisitionReceipt("tv:" + batches[1]!.id))).toMatchObject({ stage: "publication-queued", scope: "Season 2 · 1 episode" });
    expect(result.activeAcquisitions.find(w => w.job.id === f.repo.jobs.acquisitionReceipt("tv:" + batches[2]!.id))).toMatchObject({ stage: "blocked" });
    expect(result.downloads).toHaveLength(1);
    expect(result.downloads[0]).toMatchObject({ stage: "downloading", state: "downloading", job: { id: f.repo.jobs.acquisitionReceipt("tv:" + batches[0]!.id) }, sizeBytes: 100 });
    const fileId = randomUUID();
    const version = storeVideo(f.repo.tv, batches[1]!.id, { identityVerified: true }, [{ id: fileId,
      relativePath: `files/${fileId}.mkv`, sizeBytes: 100, probe: {}, episodeIds: [members[1]!.id] }]);
    stageVideo(f.repo.tv, request.targetId, version);
    f.repo.tv.event(request.targetId, batches[2]!.id, "parallel:queued-publication", "publishing", "Waiting for publication");
    const staged = await liveInventory(f, [liveTorrent(source.hash, source.directory, { labels: ["Podible TV"] })]).read();
    expect(staged.activeAcquisitions.find(w => w.job.id === f.repo.jobs.acquisitionReceipt("tv:" + batches[1]!.id))?.stage).toBe("publishing");
    expect(staged.activeAcquisitions.find(w => w.job.id === f.repo.jobs.acquisitionReceipt("tv:" + batches[2]!.id))?.stage).toBe("publication-queued");
  });

  test("TV activity links open the same show for owners and viewers of published episodes, never a private foreign show", async () => {
    await using f = await fixture();
    const foreign = f.repo.identity.upsertUser({ provider: "local", providerUserId: "activity-foreign", username: "Other viewer", isAdmin: false });
    const cases: { jobId: number; href: string | null; requestId: number; entryId: number; owner: boolean; published: boolean }[] = [];
    for (const [index, [owner, published]] of [[true, false], [true, true], [false, false], [false, true]].entries()) {
      const number = 900 + index;
      const episodes = [1, 2].map(episode => ({ key: `tvdb:${number}${episode}`, title: "Episode", airDate: "2020-01-01", runtimeMinutes: 30,
        numbering: [{ scheme: "tvdb:aired", season: 1, episode, absolute: null }] }));
      const request = f.repo.tv.request(owner ? f.user.id : foreign.id, { key: `tvdb:${number}`, tvdbId: number, tmdbId: null,
        title: `Activity TV ${number}`, aliases: [], year: 2020, anime: false, episodes, relations: [] }, {}, episodes.map(episode => episode.key));
      const { acquisition } = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial" }).primary!);
      f.setLifecycle(f.repo.jobs.acquisitionReceipt("tv:" + acquisition.id), { status: "running" });
      if (published) {
        const fileId = randomUUID();
        const version = storeVideo(f.repo.tv, acquisition.id, { identityVerified: true }, [{ id: fileId, relativePath: `files/${fileId}.mkv`,
          sizeBytes: 10, probe: {}, episodeIds: [request.episodeIds[0]!] }]);
        stageVideo(f.repo.tv, request.targetId, version, 0);
        publishVideo(f.repo.tv, request.targetId, version, 0, {verified:["tv:"+request.targetId+":"+request.episodeIds[0]!]});
        clearVideo(f.repo.tv, request.targetId, version);
      }
      cases.push({ jobId: f.repo.jobs.acquisitionReceipt("tv:" + acquisition.id), requestId: request.requestId, entryId: request.entryId, owner, published,
        href: owner || published ? `/tv/library/${request.entryId}` : null });
    }
    const result = await f.ctx().execute(f.router.routes.ops, {});
    for (const entry of cases) {
      expect(result.activeAcquisitions.find(work => work.job.id === entry.jobId)?.href).toBe(entry.href);
      if (entry.owner) expect((await f.ctx().execute(tvRouter.routes.myRequest, { requestId: entry.requestId })).request.requestId).toBe(entry.requestId);
      else await expect(f.ctx().execute(tvRouter.routes.myRequest, { requestId: entry.requestId })).rejects.toMatchObject({ code: -32003 });
      if (entry.owner || entry.published) expect((await f.ctx().execute(catalogRouter.routes.tvEntry, { entryId: entry.entryId })).availableEpisodes).toBe(entry.published ? 1 : 0);
      else await expect(f.ctx().execute(catalogRouter.routes.tvEntry, { entryId: entry.entryId })).rejects.toMatchObject({ code: -32602 });
      f.setLifecycle(entry.jobId, { status: "failed", error: "TV source unavailable" });
    }
    const afterFixtureWrites = f.db.query("SELECT total_changes() AS n").get();
    const failed = await f.ctx().execute(f.router.routes.ops, {});
    for (const entry of cases) expect(failed.incidents.find(incident => incident.jobId === entry.jobId)?.href).toBe(entry.href);
    expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(afterFixtureWrites);
  });

  test("Activity issues a fixed number of domain queries as book, movie and TV acquisitions grow", async () => {
    await using f = await fixture();
    const seed = (n: number) => {
      const book = f.repo.catalog.createBook({ title: `Activity book ${n}`, author: "Writer" });
      const {id} = f.repo.jobs.admit({kind:"book",bookId:book.id,formats:["audio"]}).primary!.acquisition;
      f.setLifecycle(f.repo.jobs.acquisitionReceipt(id), {status:"running"});
      movieAcquisition(f, n);
      const episodes = [1, 2].map(episode => ({
        key: `tvdb:${n * 10 + episode}`, title: `Episode ${episode}`, airDate: "2020-01-01", runtimeMinutes: 30,
        numbering: [{ scheme: "tvdb:aired", season: 1, episode, absolute: null }],
      }));
      const request = f.repo.tv.request(f.user.id, { key: `tvdb:${n}`, tvdbId: n, tmdbId: null,
        title: `Activity TV ${n}`, aliases: [], year: 2020, anime: false, episodes, relations: [] }, {}, episodes.map(ep => ep.key));
      const { acquisition } = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", episodes: request.episodeIds }).primary!);
      f.setLifecycle(f.repo.jobs.acquisitionReceipt("tv:" + acquisition.id), { status: "running" });
    };
    const measure = async () => {
      const query = f.db.query;
      let calls = 0;
      f.db.query = function (this: Database, ...args: Parameters<typeof query>) {
        calls++;
        return query.apply(this, args);
      } as typeof query;
      try {
        const result = await f.ctx().execute(f.router.routes.ops, {});
        expect(result.diagnostics.warnings).toEqual([]);
        return { result, calls };
      } finally { f.db.query = query; }
    };
    seed(1000);
    const small = await measure();
    for (let n = 1001; n < 1033; n++) seed(n);
    const large = await measure();
    expect(small.result.summary.activeAcquisitions).toBe(3);
    expect(large.result.summary.activeAcquisitions).toBe(99);
    expect(large.result.activeAcquisitions.filter(row => row.scope === "Season 1 · 2 episodes")).toHaveLength(33);
    expect(large.calls).toBe(small.calls);
    expect(large.calls).toBeLessThan(30);
  });

  test("cancelling a scheduled retry removes its active acquisition and future automatic wake", async () => {
    await using f = await fixture();
    const book = f.repo.catalog.createBook({ title:"Scheduled import", author:"Writer" });
    const source = path.join(f.root, "source.mp3");
    await fs.writeFile(source, silentMp3());
    const {jobId} = await f.ctx().execute(importRouter.routes.manual,
      {bookId:book.id, mediaType:"audio", path:source}, "import.manual");
    const claim = claimOperation(f.repo.operations, "local_files", {concurrency:1,leaseMs:60_000})!;
    f.repo.operations.advance(claim, () => ({to:"retry",limit:2,at:Date.now()+60_000,reason:"Old retry error"}));
    expect(f.repo.jobs.getJob(jobId)?.next_run_at).not.toBeNull();
    f.repo.jobs.cancel(jobId);
    const result = await f.ctx().execute(f.router.routes.ops, { includeJobs: true });
    expect(result.diagnostics.recentJobs.find(item => item.id === jobId)).toMatchObject({
      status: "cancelled", recovery: "cancelled", error: null, nextWakeAt: null,
    });
    expect(result.activeAcquisitions).toEqual([]);
    expect(result.incidents).toEqual([]);
    expect(result.summary.nextWakeAt).toBeNull();
  });

  test("pressure on a shared volume produces one actionable warning, not an alert per format", async () => {
    await using f = await fixture();
    f.settings.retention.minimumFreeBytes = Number.MAX_SAFE_INTEGER;
    f.repo.settings.updateSettings(f.settings);
    const warnings = (await f.ctx().execute(f.router.routes.ops, {})).incidents.filter(i => i.code === "storage-capacity");
    expect(warnings).toHaveLength(1);
    expect(warnings[0]!.detail).toContain("books, movies");
    expect(warnings[0]!.detail).not.toContain("TV");
  });

  test("storage separates capacity from mount identity, unknown/missing paths never become success", async () => {
    await using f = await fixture();
    let result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.storage.find((store) => store.media === "book")).toMatchObject({ capacityState: "known", identityState: "unknown" });
    expect(result.storage.find((store) => store.media === "movie")).toMatchObject({ capacityState: "known", identityState: "verified" });
    expect(result.storage.find((store) => store.media === "tv")).toMatchObject({ capacityState: "unknown", identityState: "unknown", totalBytes: null, availableBytes: null });
    await fs.writeFile(path.join(f.settings.movies.managedRoot, "objects", ".podible-content.json"), JSON.stringify({ id: randomUUID() }));
    result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.storage.find((store) => store.media === "movie")).toMatchObject({ capacityState: "known", identityState: "mismatch" });
    expect(result.incidents.some((item) => item.code === "storage-identity")).toBe(true);
  });

  test("recent diagnostics are lazy, bounded, normalized and include TV/feed job types", async () => {
    await using f = await fixture();
    for (let n = 0; n < 35; n++) f.job({ type: n % 2 ? "tv_feed_match" : "indexer_feed_sync" }, { status: "succeeded", error: null });
    f.job({ type: "tv_sync" }, { status: "failed", error: `Error ${secretUrl} ${ownerToken}` });
    let reads = 0;
    const original = f.repo.jobs.listRecentJobs.bind(f.repo.jobs);
    f.repo.jobs.listRecentJobs = (limit) => { reads++; return original(limit); };
    expect((await f.ctx().execute(f.router.routes.ops, {})).diagnostics.recentJobs).toEqual([]);
    expect(reads).toBe(0);
    const result = await f.ctx().execute(f.router.routes.ops, { includeJobs: true });
    expect(reads).toBe(1);
    expect(result.diagnostics.recentJobs).toHaveLength(30);
    expect(result.diagnostics.recentJobs[0]!.type).toBe("tv_sync");
    expect(result.diagnostics.recentJobs.some((job) => job.type === "tv_feed_match")).toBe(true);
    expect(JSON.stringify(result)).not.toContain(providerKey);
    expect(JSON.stringify(result)).not.toContain(ownerToken);
    expect(JSON.stringify(result)).not.toContain("payload_json");
  });

  test("scheduled book cards retain the action and use exact saved provider waits when available", async () => {
    await using f = await fixture();
    const book = f.repo.catalog.createBook({ title: "Salt, Fat, Acid, Heat", author: "Samin Nosrat" });
    const {id} = f.repo.jobs.admit({kind:"book",bookId:book.id,formats:["audio"]}).primary!.acquisition;
    let result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.activeAcquisitions[0]).toMatchObject({ title: book.title, stage: "Finding audiobook editions" });
    const claim = claimOperation(f.repo.operations, acquisitionWork.kind, { ...acquisitionWork, id: "acquisition:"+id })!;
    f.repo.operations.advance(claim, () => ({to:"waiting",stage:"run",deadline:Date.now()+60_000}));
    result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.activeAcquisitions[0]).toMatchObject({ stage: "Waiting for providers before retrying the audiobook search.",
      job: { recovery: "scheduled-wake" } });
  });

  test("journal failure is explicitly unknown and read methods never initialize missing settings", async () => {
    await using f = await fixture();
    f.repo.jobs.schedule({type:"metadata_hydration"});
    const original = f.repo.jobs.listActivityJobs;
    f.repo.jobs.listActivityJobs = () => { throw new Error(secretUrl); };
    const result = await f.ctx().execute(f.router.routes.ops, {});
    expect(result.incidents).toContainEqual(expect.objectContaining({ code: "execution-state-unknown", recovery: "unknown" }));
    expect(result.diagnostics.warnings.join(" ")).toContain("incomplete");
    expect(JSON.stringify(result)).not.toContain(providerKey);
    f.repo.jobs.listActivityJobs = original;
    f.db.exec("DELETE FROM settings");
    const before = f.db.query("SELECT total_changes() AS n").get();
    await f.ctx().execute(f.router.routes.users, {});
    await f.ctx().execute(f.router.routes.ops, {});
    await f.ctx().execute(f.router.routes.plexServers, {});
    expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
    expect(f.db.query("SELECT * FROM settings").all()).toEqual([]);
  });
});

describe("bounded transactional full-library refresh", () => {
  test("repeated requests share one bounded operation while completion allows a new refresh", async () => {
    await using f = await fixture();
    const results = await Promise.all(Array.from({ length: 8 }, () => f.ctx().execute(f.router.routes.refresh, {})));
    expect(new Set(results.map((result) => result.jobId)).size).toBe(1);
    expect(results.filter((result) => !result.shared)).toHaveLength(1);
    const first = results[0]!.jobId;
    expect(f.repo.jobs.getJob(first)!.max_attempts).toBe(2);
    expect(f.repo.jobs.listActivityJobs().filter(job => job.status === "queued" || job.status === "running")).toHaveLength(1);
    f.setLifecycle(first, { status: "succeeded" });
    const next = await f.ctx().execute(f.router.routes.refresh, {});
    expect(next.shared).toBe(false);
    expect(next.jobId).not.toBe(first);
  });

  test("a persisted refresh retry is shared without scheduling duplicate work", async () => {
    await using f = await fixture();
    const job = f.job({ type: "full_library_refresh" }, { status: "failed", error: "Failed refresh" });
    f.repo.jobs.retry(job.id);
    expect(await f.ctx().execute(f.router.routes.refresh, {})).toEqual({ jobId: job.id, shared: true });
    const ops = await f.ctx().execute(f.router.routes.ops, { includeJobs: true });
    expect(ops.diagnostics.recentJobs.find((item) => item.id === job.id)?.recovery).toBe("queued");
  });

  test("a rejected operation rolls back refresh and a write guard prevents all refresh effects", async () => {
    await using f = await fixture();
    const refreshRows = f.db.query("SELECT receipt, status FROM operations WHERE kind='full_library_refresh'");
    f.db.exec(`CREATE TRIGGER reject_refresh AFTER INSERT ON operations WHEN NEW.kind='full_library_refresh'
      BEGIN SELECT RAISE(ABORT, 'refresh rejected'); END`);
    await expect(f.ctx().execute(f.router.routes.refresh, {})).rejects.toThrow("refresh rejected");
    expect(refreshRows.all()).toEqual([]);
    expect(f.repo.jobs.listJobsByType("full_library_refresh")).toEqual([]);
    f.db.exec("DROP TRIGGER reject_refresh");
    const fenced = testStores(f.db, () => { throw new Error("stale execution"); });
    await expect(f.ctx({}, fenced).execute(f.router.routes.refresh, {})).rejects.toThrow("stale execution");
    expect(refreshRows.all()).toEqual([]);
    const accepted = await f.ctx().execute(f.router.routes.refresh, {});
    expect(accepted.shared).toBe(false);
    expect(refreshRows.all()).toEqual([{receipt:accepted.jobId,status:"ready"}]);
  });
});

test("normalized errors never return raw messages or misclassify credential-bearing outage URLs", () => {
  expect(explainFailure(`HTTP 503 ${secretUrl}`)?.code).toBe("provider-unavailable");
  expect(explainFailure(`HTTP 429 ${secretUrl}; check credentials`)?.code).toBe("provider-cooldown");
  expect(explainFailure(`HTTP 401 ${secretUrl}`)?.code).toBe("provider-configuration");
  expect(explainFailure("Your client is not on the whitelist")?.code).toBe("tracker-client-not-allowed");
  for (const raw of [secretUrl, `Bearer ${ownerToken}`, `apiKey=${providerKey}`, "ENOSPC", "mount identity changed"])
    expect(JSON.stringify(explainFailure(raw))).not.toContain(providerKey);
  expect(explainFailure(null)).toBeNull();
});

test("Activity preserves stopped legacy checks without reviving a retired dispatch or unrelated work", async () => {
  await using f = await fixture();
  const book = f.repo.catalog.createBook({ title: "Example", author: "Writer" });
  const store = f.repo.operations;
  const kind = "dispatch-selected-copies", id = kind + ":" + "a".repeat(64);
  const stop = (key: string, type: string) => {
    store.enqueue(key, type, "enqueue", { scope: { media: "audio", targetId: book.id }, acquisitionId: 1, selectedKey: secretUrl });
    const claim = claimOperation(store, type, { leaseMs: 10000, concurrency: 1 })!;
    store.advance(claim, () => ({ to: "retry", limit: 1, at: Date.now(), reason: providerKey }));
  };
  stop(id, kind);
  const other = kind + ":" + "b".repeat(64);
  stop(other, "other");
  const read = async () => (await f.ctx().execute(f.router.routes.ops, {})).incidents.filter(i => i.copyDispatchId);
  const incidents = await read();
  expect(incidents).toHaveLength(1);
  expect(incidents[0]).toMatchObject({ title: "Example: cross-seeding", href: "/book/" + book.id,
    copyDispatchId: id, jobId: null, recovery: "unknown" });
  expect(JSON.stringify(incidents)).not.toContain(providerKey);
  const retry = (id: string) => f.ctx().execute(f.router.routes.retryCopyDispatch, { id });
  await expect(retry(other)).rejects.toMatchObject({ code: -32602 });
  await expect(retry(id)).rejects.toMatchObject({ code: -32602 });
  expect(await read()).toEqual(incidents);
  expect(incidents[0]!.detail).toContain("backfill");
  expect(store.get(id)).toMatchObject({ stage: "enqueue", status: "failed", failures: 1 });
  expect(store.get(other)?.status).toBe("failed");
});
