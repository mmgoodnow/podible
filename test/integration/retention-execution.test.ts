import { expect, spyOn, test } from "bun:test";
import { AttemptStore, InventoryStore, VersionStore } from "@podible/lifecycle/store";
import { setJob } from "../fixtures/jobs";
import { promises as fs } from "node:fs";
import { randomUUID } from "node:crypto";
import os from "node:os";
import path from "node:path";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { openDatabase } from "../../src/db";
import { publishSharedVersion, requestSharedItem } from "../fixtures/shared-version";
import { TorrentRecordsRepo } from "../../src/media/torrent-records";
import { BooksRepo } from "../../src/repo";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { movieViewEntries, reconcileMovieView } from "../../src/movies/publication";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { testWorker } from "../fixtures/native-worker";
import type { WorkerContext } from "../../src/worker/context";
import { LostLease } from "../../src/runtime/lease";
import { DEFAULT_RETENTION_POLICY, retentionPreviewSchema } from "../../src/media/retention-policy-types";
import { inspectRetentionCandidate, previewRetention, queueMovieEviction, type RetentionAdapters } from "../../src/media/retention-policy";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";
import { runRetentionCleanup } from "../../src/media/retention-execution";
import { RetentionRepo } from "../../src/media/retention-repo";
import { RetentionService } from "../../src/media/retention-service";
import { TvRetentionService } from "../../src/media/tv-retention";
import { pressureSeason } from "../fixtures/pressure-season";
import type { TvRetentionAudit } from "../../src/media/tv-retention-types";

const clientId = "transmission:11111111-1111-4111-8111-111111111111";
const facts = { identityVerified: true, cut: "theatrical", source: "web" as const, width: 1920, height: 1080,
  videoCodec: "h264", dynamicRange: "sdr" as const, audioLanguages: ["en"], proper: false };

async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "retention-execution-")));
  const databasePath = path.join(root, "app.sqlite");
  let db = openDatabase(databasePath);
  let repo = new BooksRepo(db);
  const settings = repo.getSettings();
  settings.movies.managedRoot = path.join(root, "movies");
  settings.movies.plexViewPath = "/fixture/movies";
  settings.movies.plexUrl = "https://plex.invalid";
  settings.movies.plexToken = "private-plex-secret";
  settings.movies.plexSectionId = "4";
  repo.updateSettings(settings);
  const contentRoot = path.join(settings.movies.managedRoot, "objects");
  await prepareVideoStorage(repo, contentRoot);
  const roots = { contentRoot, viewRoot: path.join(settings.movies.managedRoot, "views", "plex", "movies"), serverViewRoot: settings.movies.plexViewPath };
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "retention-test", username: "viewer", isAdmin: true });
  const watches = new Map<number, { state: "watched" | "unwatched" | "unknown"; coverage: "global-all-users" | "unknown";
    playCount: number | null; lastViewedAt: string | null; activePlayback: "active" | "none" | "unknown" }>();
  const torrents = new Map<string, Record<string, unknown>>();
  let available = 0, watchCalls = 0;
  const rpcCalls: string[] = [];
  const adapters: RetentionAdapters = {
    watchHistory: async ({ tmdbId }) => { watchCalls++; return watches.get(tmdbId)!; },
    reclaimableAllocation: async (file) => file.allocatedBytes,
    observeDisk: async (directory) => ({ ...await observeRetentionDisk(directory), availableBytes: available }),
    transmission: { clientId, rpc: { call: async (method, args) => {
      rpcCalls.push(method); expect(method).toBe("torrent-get");
      return { torrents: (args!.ids as string[]).map((hash) => torrents.get(hash)).filter(Boolean) };
    } } },
  };
  const context: WorkerContext = { get repo() { return repo; }, getSettings: () => repo.getSettings(), onLog() {} };
  const saved = new Map<string, unknown>();
  const execution: NonNullable<WorkerContext["execution"]> = { key: "retention-fixture", assertActive() {}, sleep: async () => {},
    run: async <T>(name: string, action: () => T | Promise<T>) => {
      if (saved.has(name)) return structuredClone(saved.get(name)) as T;
      const result = await action(); saved.set(name, structuredClone(result)); return result;
    } };
  const add = async (number: number, playCount = 1, viewedDaysAgo = 180, parts = 1) => {
    const movie = { tmdbId: number, title: `Owned movie ${number}`, originalTitle: `Owned movie ${number}`, year: 2020,
      overview: "Fixture", originalLanguage: "en", posterUrl: null, imdbId: null };
    const requested = repo.movies.request(user.id, movie, defaultVideoQualityPolicy);
    const acquisition = repo.movies.startAcquisition(requested.targetId, "initial", () => repo.createJob({ type: "metadata_hydration" }).id).acquisition;
    const files = [];
    for (let index = 0; index < parts; index++) {
      const fileId = randomUUID(), relativePath = `files/${fileId.slice(0, 2)}/${fileId}.mkv`, canonical = path.join(contentRoot, relativePath);
      await fs.mkdir(path.dirname(canonical), { recursive: true });
      await fs.writeFile(canonical, Buffer.alloc(5000, number + index));
      files.push({ fileId, relativePath, canonical });
    }
    const { fileId, relativePath, canonical } = files[0]!;
    const versionId = repo.movies.recordVersion(acquisition.id, facts,
      files.map((file) => ({ id: file.fileId, relativePath: file.relativePath, sizeBytes: 5000, probe: {} })));
    repo.movies.selectVersion(requested.targetId, versionId, 0); repo.movies.finishAcquisition(acquisition.id);
    setJob(repo, acquisition.job_id!, { status: "succeeded" });
    const key = { namespace: "movie-target", id: String(requested.targetId) };
    const old = new Date(Date.now() - 90 * 86_400_000).toISOString();
    db.query("UPDATE retention_events SET created_at=? WHERE namespace=? AND resource_id=?").run(old, key.namespace, key.id);
    db.query("UPDATE lifecycle_requests SET created_at=? WHERE id=?").run(old, "movie:" + requested.requestId);
    const hash = number.toString(16).padStart(40, "0"), seedRoot = path.join(settings.movies.managedRoot, "downloads", hash);
    await fs.mkdir(seedRoot, { recursive: true });
    const seedFiles = [];
    for (const [index, file] of files.entries()) {
      const name = index ? `movie-${index}.mkv` : "movie.mkv";
      await fs.copyFile(file.canonical, path.join(seedRoot, name));
      seedFiles.push({ name, length: 5000, bytesCompleted: 5000 });
    }
    const downloadId = repo.movies.bindDownload(acquisition.id, { clientId, nativeId: hash }, { rootId: "movies", relativePath: hash }, `offer-${number}`);
    repo.releaseHealth.bindMovieVersionSource(versionId, downloadId);
    torrents.set(hash, { hashString: hash, downloadDir: seedRoot, labels: ["Podible Movies"], files: seedFiles,
      leftUntilDone: 0, secondsSeeding: 0, error: 0, status: 6 });
    watches.set(number, { state: "watched", coverage: "global-all-users", playCount,
      lastViewedAt: new Date(Date.now() - viewedDaysAgo * 86_400_000).toISOString(), activePlayback: "none" });
    await reconcileMovieView(repo.movies, roots);
    return { requested, acquisition, fileId, relativePath, canonical, versionId, key, seed: path.join(seedRoot, "movie.mkv"), hash, movie, files };
  };
  return { root, roots, contentRoot, settings, user, context, execution, adapters, add, watches, torrents, rpcCalls, saved,
    get repo() { return repo; }, get db() { return db; }, get watchCalls() { return watchCalls; },
    setAvailable(value: number) { available = value; },
    async reopen() { db.close(); db = openDatabase(databasePath); repo = new BooksRepo(db); },
    async [Symbol.asyncDispose]() { db.close(); await fs.rm(root, { recursive: true, force: true }); },
  };
}

test("reconciliation keeps the existing link when the active movie no longer matches its catalog key", async () => {
  await using f = await fixture();
  const first = await f.add(1), other = await f.add(2);
  const entry = movieViewEntries(f.repo.movies,f.roots).find(row => row.contentPath === first.canonical)!;
  const link = path.join(f.roots.viewRoot,entry.relativePath);
  const before = await fs.readlink(link);
  f.db.run("UPDATE movie_version_keys SET movie_id=? WHERE id=?",
    [f.repo.movies.target(other.requested.targetId)!.movie_id,first.versionId]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  await expect(reconcileMovieView(f.repo.movies,f.roots)).rejects.toThrow("Incomplete publication links");
  expect(await fs.readlink(link)).toBe(before);
});

test("a returning request cannot restore a version that changed movie identity", async () => {
  await using f = await fixture();
  const first = await f.add(1), other = await f.add(2);
  const targetId = first.requested.targetId;
  const queued = await queueMovieEviction(f.repo,{targetId,expectedRevision:1,reason:"Check restore"},f.adapters);
  f.repo.movies.request(f.user.id,first.movie,defaultVideoQualityPolicy);
  f.db.run("UPDATE movie_version_keys SET movie_id=? WHERE id=?",
    [f.repo.movies.target(other.requested.targetId)!.movie_id,first.versionId]);
  const revision = f.repo.movies.target(targetId)!.revision;
  expect(() => f.repo.retention.supersedeEviction(queued.evictionId,{
    verifiedPresentObjectIds:[first.fileId],verifiedAbsentObjectIds:[],
  })).toThrow("Incomplete publication links");
  expect(f.repo.movies.target(targetId)).toMatchObject({revision,active_version_id:null});
  expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
  expect(f.db.query("SELECT 1 FROM lifecycle_publications WHERE item_id=?").get("movie:" + targetId)).toBeNull();
});

test("movie cleanup protects the view while a library rebuild is queued", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Ownership test" }, f.adapters);
  const rebuild = f.repo.createJob({ type: "movie_reconcile" });
  expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/library/);
  setJob(f.repo, rebuild.id, { status: "succeeded" });
  f.repo.retention.assertEviction(queued.evictionId);
});

test("movie preview checks current claims instead of counting past searches", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const targetId = movie.requested.targetId;
  f.db.exec(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5001)
    INSERT INTO movie_attempt_keys(target_id) SELECT ${targetId} FROM n;
    INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,finished_at)
      SELECT 'movie:' || id,'upgrade','finished','2025-01-01','2025-01-02' FROM movie_attempt_keys
      WHERE id > ${movie.acquisition.id};
    INSERT INTO lifecycle_acquisition_items(acquisition_id,item_id)
      SELECT 'movie:' || id,'movie:' || target_id FROM movie_attempt_keys WHERE id > ${movie.acquisition.id}`);
  expect((await inspectRetentionCandidate(f.repo, targetId, f.adapters)).candidate.eligible).toBe(true);
  new AttemptStore(f.db).start({ id: "independent", reason: "repair",
    createdAt: new Date().toISOString(), itemIds: ["movie:" + targetId] });
  expect((await inspectRetentionCandidate(f.repo, targetId, f.adapters)).candidate.blockers).toContain("active-acquisitions");
});

for (const conflict of ["retry", "unlinked", "item"] as const) test(`movie cleanup rechecks acquisition ownership: ${conflict}`, async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const targetId = movie.requested.targetId;
  const queued = await queueMovieEviction(f.repo, { targetId, expectedRevision: 1, reason: "Ownership test" }, f.adapters);
  f.repo.retention.assertEviction(queued.evictionId);
  const job = movie.acquisition.job_id!;
  if (conflict === "retry") setJob(f.repo, job, { status: "queued" });
  if (conflict === "unlinked") f.db.run("DELETE FROM job_executions WHERE job_id=?", [job]);
  if (conflict === "item") new AttemptStore(f.db).start({ id: "independent", reason: "repair",
    createdAt: new Date().toISOString(), itemIds: ["movie:" + targetId] });
  expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/acquisition/);
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

for (const late of [false, true]) test(`movie cleanup protects an unprojected version (late=${late})`, async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  expect((await previewRetention(f.repo, f.adapters)).candidates[0]?.eligible).toBe(true);
  const queued = late && await queueMovieEviction(f.repo, {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Shared file test",
  }, f.adapters);
  publishSharedVersion(f.db, movie.fileId);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  if (queued) expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/shared/);
  else expect((await previewRetention(f.repo, f.adapters)).candidates[0]?.eligible).toBe(false);
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

test("movie eviction without compatibility views rejects an unmapped active version at the deletion fence", async () => {
  await using f = await fixture();
  const movie = await f.add(1), targetId = movie.requested.targetId;
  expect(f.db.query(`SELECT name FROM sqlite_schema
    WHERE name IN ('movie_targets','tv_targets','tv_active_episodes')`).all()).toEqual([]);
  const queued = await queueMovieEviction(f.repo, { targetId, expectedRevision: 1, reason: "Check selection" }, f.adapters);
  f.repo.retention.assertEviction(queued.evictionId);
  const item = "movie:" + targetId;
  f.db.run("INSERT INTO lifecycle_versions(id,created_at) VALUES('movie:999',datetime('now'))");
  f.db.run("INSERT INTO lifecycle_version_items(version_id,item_id) VALUES('movie:999',?)", [item]);
  f.db.run("INSERT INTO lifecycle_publications(item_id,version_id,status) VALUES(?,'movie:999','active')", [item]);
  let ran = false;
  expect(() => f.repo.retention.withEvictionFence(queued.evictionId, () => { ran = true; })).toThrow(/publication links/i);
  expect(ran).toBe(false);
});

test("a movie claim without a catalog policy key still blocks deletion of the selected version", async () => {
  await using f = await fixture();
  const movie = await f.add(1), targetId = movie.requested.targetId;
  const queued = await queueMovieEviction(f.repo, { targetId, expectedRevision: 1, reason: "Check reuse" }, f.adapters);
  f.db.run(`INSERT INTO lifecycle_items(id,work_id,format,policy_key)
    SELECT 'movie:999',work_id,format,'other' FROM lifecycle_items WHERE id=?`, ["movie:" + targetId]);
  const version = "movie:" + movie.versionId;
  f.db.transaction(() => {
    const store = new VersionStore(f.db);
    store.share(version, "movie:" + targetId, "movie:999");
    store.publish("movie:999", version);
  })();
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/selected outside/);
});

test("movie retention fingerprints scoped file metadata during inspection", async () => {
  await using f = await fixture();
  const movie = await f.add(1), other = await f.add(2);
  const inspect = (id: string) => inspectRetentionCandidate(f.repo, movie.requested.targetId, {
    ...f.adapters, watchHistory: async input => {
      f.db.run("UPDATE managed_content_file_keys SET probe_json='{\"changed\":true}' WHERE id=?", [id]);
      return f.adapters.watchHistory!(input);
    },
  });
  expect((await inspect(other.fileId)).candidate.eligible).toBe(true);
  const changed = await inspect(movie.fileId);
  expect(changed.candidate.eligible).toBe(false);
  expect(changed.detail?.observation.presence).toBe("unknown");
});

for (const missing of ["key", "inventory", "membership"]) test(`movie retention blocks a missing multipart ${missing}`, async () => {
  await using f = await fixture();
  const movie = await f.add(1, 1, 180, 2);
  const inspect = () => inspectRetentionCandidate(f.repo, movie.requested.targetId, f.adapters);
  expect((await inspect()).candidate.eligible).toBe(true);
  f.db.exec("PRAGMA foreign_keys=OFF");
  if (missing === "key") f.db.run("DELETE FROM managed_content_file_keys WHERE id=?", [movie.fileId]);
  if (missing === "inventory") f.db.run("DELETE FROM lifecycle_files WHERE id=?", ["managed:" + movie.fileId]);
  if (missing === "membership") f.db.run("DELETE FROM lifecycle_version_files WHERE file_id=?", ["managed:" + movie.fileId]);
  const result = await inspect();
  expect(result.candidate.eligible).toBe(false);
  expect(result.detail?.observation.presence).toBe("unknown");
});

test("retention protects a movie used by an additional seed", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  expect((await previewRetention(f.repo, f.adapters)).candidates[0]?.eligible).toBe(true);
  const extra = new TorrentRecordsRepo(f.db).reserve({ clientId, nativeId: "f".repeat(40) },
    { rootId: "movies", relativePath: "extra" }, "extra");
  f.db.transaction(() => {
    new InventoryStore(f.db).recordSeed("torrent:" + extra.id,extra.id,randomUUID(),new Date().toISOString(),
      [{key:movie.fileId,id:"managed:" + movie.fileId,mayArriveLater:true}]);
  })();
  expect(f.db.query("SELECT file_id FROM lifecycle_seed_consumers").values()).toEqual([[movie.fileId]]);
  expect((await previewRetention(f.repo, f.adapters)).candidates[0]?.eligible).toBe(false);
});

test("unrelated file references do not exhaust the budget; a new consumer still blocks removal", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  f.db.exec(`CREATE TABLE extra_consumer(file_id TEXT);
    WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5100)
      INSERT INTO extra_consumer SELECT 'other-' || i FROM n`);
  expect((await previewRetention(f.repo, f.adapters)).candidates[0]?.eligible).toBe(true);
  f.db.run("INSERT INTO extra_consumer VALUES(?)", [movie.fileId]);
  expect((await previewRetention(f.repo, f.adapters)).candidates[0]?.eligible).toBe(false);
});

test("retention preview is dry-run and healthy pressure loops do no candidate or provider work", async () => {
  await using f = await fixture();
  const movie = await f.add(1), before = f.db.query("SELECT total_changes() AS n").get();
  const preview = await previewRetention(f.repo, f.adapters);
  expect(retentionPreviewSchema.parse(preview)).toEqual(preview);
  expect(preview.candidates[0]).toMatchObject({ eligible: true, targetId: movie.requested.targetId });
  expect(preview.candidates[0]!.reclaimableBytes).toBe((await fs.stat(movie.canonical)).blocks * 512);
  expect(preview.candidates[0]!.reclaimableBytes).not.toBe(5000);
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
  f.setAvailable(DEFAULT_RETENTION_POLICY.minimumFreeBytes + 1);
  const job = f.repo.createJob({ type: "retention_cleanup", payload: {} });
  const calls = f.watchCalls, rpc = f.rpcCalls.length, changes = f.db.query("SELECT total_changes() AS n").get();
  await runRetentionCleanup({ ...f.context, execution: f.execution }, job, f.adapters);
  expect(f.watchCalls).toBe(calls); expect(f.rpcCalls).toHaveLength(rpc);
  expect(f.repo.retention.evictions(job.id)).toEqual([]);
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(changes);
  expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
});

test.each(["movie", "tv"])("shared disk chooses only the less popular %s and leaves the other format alone", async winner => {
  await using f = await fixture();
  const movie = await f.add(1, 2, 120);
  const settings = f.repo.getSettings();
  settings.tv.managedRoot = path.join(f.root, "tv");
  settings.tv.plexViewPath = "/fixture/tv";
  settings.tv.plexSectionId = "3";
  f.repo.updateSettings(settings);
  await prepareVideoStorage(f.repo, path.join(settings.tv.managedRoot, "objects"));
  const scope = pressureSeason(f.repo, f.user, 7);
  const audit = spyOn(TvRetentionService.prototype, "audit").mockResolvedValue({
    season: scope, eligible: true, planReclaimableBytes: 8192, revision: "b".repeat(64),
    membership: { episodeIds: f.repo.tv.activeEpisodes(scope.targetId).map(row => row.episode_id) },
    watch: { episodes: Array.from({ length: 10 }, () => ({ playCount: winner === "tv" ? 1 : 3, lastViewedAt: "2020-01-01" })) },
  } as unknown as TvRetentionAudit);
  const evict = spyOn(TvRetentionService.prototype, "evict").mockResolvedValue({ status: "queued", evictionId: randomUUID(), jobId: 99, blockers: [] });
  try {
    const job = f.repo.createJob({ type: "retention_cleanup" });
    await runRetentionCleanup({ ...f.context, execution: f.execution, tvRetentionAdapters: { observeDisk: f.adapters.observeDisk } }, job, f.adapters);
    expect(audit).toHaveBeenCalledTimes(1);
    expect(evict).toHaveBeenCalledTimes(winner === "tv" ? 1 : 0);
    expect(f.repo.retention.evictions(job.id)).toHaveLength(winner === "movie" ? 1 : 0);
    expect(f.repo.retention.get(movie.key)?.desiredPresence).toBe(winner === "tv" ? "present" : "evicted");
  } finally {
    audit.mockRestore();
    evict.mockRestore();
  }
});

test("pressure leaves test requests to their seed-time retirement policy", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  f.repo.transaction(() => f.repo.testRequests.mark("movie", movie.requested.targetId, movie.requested.requestId, f.user.id));
  const job = f.repo.createJob({ type: "retention_cleanup" });
  await runRetentionCleanup({ ...f.context, execution: f.execution }, job, f.adapters);
  expect(f.repo.retention.evictions(job.id)).toEqual([]);
  expect(f.repo.retention.get(movie.key)?.desiredPresence).toBe("present");
});

test("eviction intent, selection retirement and outbox roll back together on enqueue failure", async () => {
  await using f = await fixture(); const movie = await f.add(1);
  f.db.exec("CREATE TRIGGER reject_retention_job BEFORE INSERT ON job_executions BEGIN SELECT RAISE(ABORT,'fixture outbox unavailable'); END");
  await expect(queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Operator cleanup" }, f.adapters)).rejects.toThrow("outbox unavailable");
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", revision: 1 });
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
  expect(f.db.query("SELECT COUNT(*) AS n FROM retention_evictions").get()).toEqual({ n: 0 });
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

test("pressure ranks inspected low-watch/old-watch targets, preserves seeds and measures free space before stopping", async () => {
  await using f = await fixture();
  const popular = await f.add(1, 8, 300), newer = await f.add(2, 1, 90), oldest = await f.add(3, 1, 300);
  f.adapters.afterCheckpoint = async (name) => { if (name === "file-unlinked") f.setAvailable(DEFAULT_RETENTION_POLICY.minimumFreeBytes + 123); };
  const job = f.repo.createJob({ type: "retention_cleanup", payload: {} });
  await runRetentionCleanup({ ...f.context, execution: f.execution }, job, f.adapters);
  const plans = f.repo.retention.evictions(job.id);
  expect(plans).toHaveLength(1); expect(plans[0]!.plan.targetId).toBe(oldest.requested.targetId);
  expect(plans[0]!.result).toMatchObject({ observedAvailableDeltaBytes: DEFAULT_RETENTION_POLICY.minimumFreeBytes + 123, attributedFreedBytes: null });
  await expect(fs.lstat(oldest.canonical)).rejects.toMatchObject({ code: "ENOENT" });
  expect(f.repo.retention.get(oldest.key)).toMatchObject({ desiredPresence: "evicted", actualPresence: "missing" });
  expect(f.repo.movies.target(oldest.requested.targetId)!.active_version_id).toBeNull();
  expect(f.repo.movies.version(oldest.versionId)).not.toBeNull();
  for (const movie of [popular, newer, oldest]) expect((await fs.stat(movie.seed)).size).toBe(5000);
  for (const movie of [popular, newer]) expect((await fs.stat(movie.canonical)).size).toBe(5000);
  expect(f.rpcCalls.every((method) => method === "torrent-get")).toBe(true);
});

test.each(["fresh", "untracked", "unwatched", "unknown-watch", "active-playback", "unknown-playback", "unknown-allocation", "seed-unverified", "hardlink", "active-acquisition"])("%s evidence blocks both preview eligibility and operator deletion", async (kind) => {
  await using f = await fixture(); const movie = await f.add(1);
  const watch = f.watches.get(1)!;
  if (kind === "fresh") f.db.query("UPDATE retention_events SET created_at=? WHERE namespace='movie-target' AND resource_id=?").run(new Date().toISOString(), movie.key.id);
  if (kind === "untracked") { f.db.query("DELETE FROM retention_events WHERE resource_id=?").run(movie.key.id); f.db.query("DELETE FROM retention_resources WHERE resource_id=?").run(movie.key.id); }
  if (kind === "unwatched") { watch.state = "unwatched"; watch.playCount = 0; }
  if (kind === "unknown-watch") watch.coverage = "unknown";
  if (kind === "active-playback") watch.activePlayback = "active";
  if (kind === "unknown-playback") watch.activePlayback = "unknown";
  if (kind === "unknown-allocation") f.adapters.reclaimableAllocation = async () => null;
  if (kind === "seed-unverified") f.torrents.clear();
  if (kind === "hardlink") await fs.link(movie.canonical, path.join(f.root, "foreign-link.mkv"));
  if (kind === "active-acquisition") f.repo.movies.startAcquisition(movie.requested.targetId, "upgrade", () => f.repo.createJob({ type: "metadata_hydration" }).id);
  const inspected = await inspectRetentionCandidate(f.repo, movie.requested.targetId, f.adapters);
  expect(inspected.candidate.eligible).toBe(false);
  await expect(queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Operator cleanup" }, f.adapters)).rejects.toThrow("blocked");
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
});

test.each(["re-request", "replacement", "sharing", "playback"])("fresh %s after intent retirement fences execution without claiming missing bytes", async (kind) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Operator cleanup" }, f.adapters);
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "evicted", actualPresence: "unknown" });
  f.adapters.afterCheckpoint = async (name) => {
    if (name !== "view-retired") return;
    if (kind === "re-request") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    if (kind === "replacement") { await fs.unlink(movie.canonical); await fs.writeFile(movie.canonical, Buffer.alloc(5000, 99)); }
    if (kind === "sharing") await fs.link(movie.canonical, path.join(f.root, "new-shared-link.mkv"));
    if (kind === "playback") f.watches.get(1)!.activePlayback = "active";
  };
  const run = runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters);
  if (kind === "re-request") await expect(run).resolves.toBe("done");
  else await expect(run).rejects.toThrow();
  const plan = f.repo.retention.eviction(queued.evictionId)!;
  if (kind === "re-request") {
    expect(plan.result).toMatchObject({ outcome: "superseded", selectionRestored: true });
    expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
  } else expect(plan.finishedAt).toBeNull();
  expect(f.repo.retention.get(movie.key)!.actualPresence).not.toBe("missing");
  expect((await fs.stat(movie.seed)).size).toBe(5000);
});

test.each(["staging-created", "staging-initialized", "view-retired", "file-staged", "file-unlinked"])("SQLite worker restart recovers eviction after %s without deleting seed storage or replaying intent", async (checkpoint) => {
  await using f = await fixture(); const movie = await f.add(1, 1, 180, 2);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Crash acceptance" }, f.adapters);
  f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(queued.jobId);
  let once = true;
  f.adapters.afterCheckpoint = async (name) => {
    expect(f.context.activeLocks?.has("*")).toBe(true);
    if (once && name === checkpoint) { once = false; throw new Error("fixture execution interrupted"); }
  };

  const start = () => testWorker(f.context, {  processJob: (ctx, job) => runRetentionCleanup(ctx, job, f.adapters) });
  let runtime = await start();
  const until = async (status: "failed" | "succeeded") => {
    const deadline = Date.now() + 8000;
    while (f.repo.getJob(queued.jobId)?.status !== status && Date.now() < deadline) { await runtime.reconcile(); await Bun.sleep(10); }
    expect(f.repo.getJob(queued.jobId)?.status).toBe(status);
  };
  try {
    await until("failed");
    expect(f.repo.listActivityJobs().some(job => job.status === "failed")).toBe(true);
    expect(f.repo.retention.get(movie.key)!.actualPresence).not.toBe("missing");
    const runId = f.repo.getJobExecution(queued.jobId)!.run_id;
    const receipts = f.repo.operations.get(runId)?.state_json;
    expect(receipts).toBeTruthy();
    if (checkpoint.startsWith("staging-")) {
      await expect(fs.lstat(path.join(f.contentRoot, ".podible-retention"))).rejects.toMatchObject({ code: "ENOENT" });
      expect((await fs.readdir(f.contentRoot)).some((name) => name.startsWith(".podible-retention-init-"))).toBe(true);
    }
    await runtime.stop(); await f.reopen();
    f.repo.retryJob(queued.jobId); runtime = await start(); await runtime.reconcile();
    await until("succeeded");
    expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).not.toBeNull();
    expect(f.repo.retention.evictions(queued.jobId)).toHaveLength(1);
    expect(f.repo.retention.events(movie.key).filter((event) => event.action === "evicted")).toHaveLength(1);
    expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "evicted", actualPresence: "missing" });
    for (const file of movie.files) await expect(fs.lstat(file.canonical)).rejects.toMatchObject({ code: "ENOENT" });
    expect(f.repo.getJobStatus(queued.jobId)).toBe("succeeded");
    expect((await fs.stat(movie.seed)).size).toBe(5000);
    expect(f.repo.movies.version(movie.versionId)).not.toBeNull();
  } finally { await runtime.stop(); }
}, 20_000);

test("a stale cleanup cannot outlive newer shared demand across restart", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const targetId = movie.requested.targetId;
  const now = Date.now(), day = 86_400_000;
  const queued = await queueMovieEviction(f.repo, { targetId, expectedRevision: 1, reason: "Interrupted cleanup" },
    { ...f.adapters, now: () => now - 45 * day });
  requestSharedItem(f.db, "movie:" + targetId, new Date(now - 40 * day).toISOString());
  await f.reopen();
  expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/demand/);
  await runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters);
  expect(f.repo.retention.eviction(queued.evictionId)!.result).toMatchObject({ outcome: "superseded", selectionRestored: true });
  expect(f.repo.movies.target(targetId)?.active_version_id).toBe(movie.versionId);
  expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
});

test("fresh shared demand protects a movie before cleanup", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  requestSharedItem(f.db, "movie:" + movie.requested.targetId);
  const preview = await inspectRetentionCandidate(f.repo, movie.requested.targetId, f.adapters);
  expect(preview.candidate.blockers).toContain("fresh-or-unknown-request");
});

for (const source of ["movie request", "shared demand"]) test.each(["file-staged", "file-unlinked"])(`new demand at %s restores proven bytes or preserves honest missing recovery (${source})`, async (checkpoint) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Demand race" }, f.adapters);
  f.adapters.afterCheckpoint = async (name) => {
    if (name !== checkpoint) return;
    if (source === "shared demand") requestSharedItem(f.db, "movie:" + movie.requested.targetId);
    else f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
  };
  await expect(runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters)).resolves.toBe("done");
  const restored = checkpoint === "file-staged", result = f.repo.retention.eviction(queued.evictionId)!;
  expect(result.finishedAt).not.toBeNull();
  expect(result.result).toMatchObject({ outcome: "superseded", selectionRestored: restored,
    verifiedPresentObjectIds: restored ? [movie.fileId] : [], verifiedAbsentObjectIds: restored ? [] : [movie.fileId] });
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: restored ? "present" : "missing" });
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(restored ? movie.versionId : null);
  expect(f.repo.retention.retiredFileIds(movie.requested.targetId)).toEqual(restored ? [] : [movie.fileId]);
  if (restored) expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
  else await expect(fs.lstat(movie.canonical)).rejects.toMatchObject({ code: "ENOENT" });
  await expect(fs.lstat(path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`))).rejects.toMatchObject({ code: "ENOENT" });
});

test.each(["before-start", "between-proofs"])("new demand %s restores selection without deleting still-canonical members", async (boundary) => {
  await using f = await fixture(); const movie = await f.add(1, 1, 180, 2);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Proof demand race" }, f.adapters);
  if (boundary === "before-start") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
  const execution: NonNullable<WorkerContext["execution"]> = { ...f.execution, run: async <T>(name: string, action: () => T | Promise<T>) => {
    const result = await f.execution.run(name, action);
    if (boundary === "between-proofs" && name === `retention:${queued.evictionId}:proof:${movie.files[0]!.fileId}`)
      f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    return result;
  } };
  await expect(runRetentionCleanup({ ...f.context, execution }, f.repo.getJob(queued.jobId)!, f.adapters)).resolves.toBe("done");
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: "present" });
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
  expect(f.repo.retention.eviction(queued.evictionId)!.result).toMatchObject({ outcome: "superseded", verifiedAbsentObjectIds: [] });
  for (const file of movie.files) expect((await fs.stat(file.canonical)).size).toBe(5000);
});

test("cleanup without durable execution cannot commit eviction intent", async () => {
  await using f = await fixture(); const movie = await f.add(1);
  const job = f.repo.createJob({ type: "retention_cleanup", payload: {} }), before = f.db.query("SELECT total_changes() AS n").get();
  await expect(runRetentionCleanup(f.context, job, f.adapters)).rejects.toThrow("requires durable execution");
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", revision: 1 });
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
});

test.each(["file-staged", "file-unlinked", "file-restored-linked", "demand-superseded"])("SQLite restart settles newer demand after %s", async (checkpoint) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Demand restart" }, f.adapters);
  f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(queued.jobId);
  let interrupted = false;
  f.adapters.afterCheckpoint = async (name) => {
    if (checkpoint === "file-restored-linked" || checkpoint === "demand-superseded") {
      if (name === "file-staged") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    }
    if (!interrupted && name === checkpoint) { interrupted = true; throw new Error("demand restart interrupted"); }
  };
  const start = () => testWorker(f.context, {
     processJob: (ctx, job) => runRetentionCleanup(ctx, job, f.adapters),
  });
  let runtime = await start();
  const until = async (status: "failed" | "succeeded") => {
    const deadline = Date.now() + 8000;
    while (f.repo.getJob(queued.jobId)?.status !== status && Date.now() < deadline) { await runtime.reconcile(); await Bun.sleep(10); }
    expect(f.repo.getJob(queued.jobId)?.status).toBe(status);
  };
  try {
    await until("failed");
    expect(f.repo.getJob(queued.jobId)!.error).toBe("retention_cleanup-failed");
    await runtime.stop(); await f.reopen();
    f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    f.repo.retryJob(queued.jobId); runtime = await start(); await until("succeeded");
    const present = checkpoint !== "file-unlinked";
    expect(f.repo.retention.eviction(queued.evictionId)!.result).toMatchObject({ outcome: "superseded" });
    expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: present ? "present" : "missing" });
    expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(present ? movie.versionId : null);
    if (present) {
      expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
      expect((await fs.stat(movie.canonical)).nlink).toBe(1);
      const manifest = JSON.parse(await fs.readFile(path.join(f.roots.viewRoot, ".podible-view.json"), "utf8"));
      expect(JSON.stringify(manifest)).toContain(movie.relativePath);
    }
    await expect(fs.lstat(path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`))).rejects.toMatchObject({ code: "ENOENT" });
  } finally { await runtime.stop(); }
}, 20_000);

test.each(["original", "same-size replacement"])("movie view repair after demand-superseded checks canonical bytes: %s", async kind => {
  await using f = await fixture();
  const movie = await f.add(1);
  const entry = movieViewEntries(f.repo.movies, f.roots).find(row => row.contentPath === movie.canonical)!;
  const link = path.join(f.roots.viewRoot, entry.relativePath);
  const target = await fs.readlink(link);
  const original = await fs.readFile(movie.canonical);
  const { evictionId, jobId } = await queueMovieEviction(f.repo, {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Interrupted view repair",
  }, f.adapters);
  f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [jobId]);
  const tick = () => operationDispatcher({ ...f.context, retentionAdapters: f.adapters })();
  const interruption = new Error("Interrupted before movie view repair");
  f.adapters.afterCheckpoint = async name => {
    if (name === "file-staged") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    if (name === "demand-superseded") throw interruption;
  };
  await expect(tick()).rejects.toBe(interruption);
  await f.reopen();
  delete f.adapters.afterCheckpoint;
  expect(f.repo.getJobStatus(jobId)).toBe("failed");
  expect(f.repo.retention.eviction(evictionId)!.result).toMatchObject({
    outcome: "superseded", selectionRestored: true, verifiedPresentObjectIds: [movie.fileId],
  });
  await expect(fs.lstat(link)).rejects.toMatchObject({ code: "ENOENT" });
  expect(await fs.readFile(movie.canonical)).toEqual(original);
  const foreign = Buffer.alloc(original.length, 99);
  if (kind === "same-size replacement") {
    await fs.rename(movie.canonical, movie.canonical + ".original");
    await fs.writeFile(movie.canonical, foreign, { flag: "wx" });
  }
  f.repo.retryJob(jobId);
  if (kind === "original") {
    expect(await tick()).toBe(true);
    expect(f.repo.getJobStatus(jobId)).toBe("succeeded");
    expect(await fs.readlink(link)).toBe(target);
  } else {
    const [retry] = await Promise.allSettled([tick()]);
    const repaired = await fs.readlink(link).catch(error => {
      if (error.code === "ENOENT") return null;
      throw error;
    });
    expect(await fs.readFile(movie.canonical)).toEqual(foreign);
    expect({ retry: retry.status, job: f.repo.getJobStatus(jobId), link: repaired })
      .toEqual({ retry: "rejected", job: "failed", link: null });
  }
  expect(await fs.readFile(movie.seed)).toEqual(original);
});

test.each(["file-staged", "file-unlinked", "demand-superseded"])("pressure job restart resumes its existing plan after %s", async (checkpoint) => {
  await using f = await fixture(); const movie = await f.add(1);
  const job = f.repo.createJob({ type: "retention_cleanup", payload: {}, maxAttempts: 1 });
  let interrupted = false;
  f.adapters.afterCheckpoint = async (name) => {
    if (name !== "intent-committed") expect(f.context.activeLocks?.has("*")).toBe(true);
    if (checkpoint === "demand-superseded" && name === "file-staged") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    if (!interrupted && name === checkpoint) { interrupted = true; throw new Error("pressure restart interrupted"); }
  };
  const start = () => testWorker(f.context, {
     processJob: (ctx, row) => runRetentionCleanup(ctx, row, f.adapters),
  });
  let runtime = await start();
  const until = async (status: "failed" | "succeeded") => {
    const deadline = Date.now() + 8000;
    while (f.repo.getJob(job.id)?.status !== status && Date.now() < deadline) { await runtime.reconcile(); await Bun.sleep(10); }
    expect(f.repo.getJob(job.id)?.status).toBe(status);
  };
  try {
    await until("failed");
    expect(f.repo.getJob(job.id)!.error).toBe("retention_cleanup-failed");
    const plan = f.repo.retention.evictions(job.id)[0]!;
    expect(plan).toBeDefined();
    await runtime.stop(); await f.reopen();
    f.repo.retryJob(job.id); runtime = await start(); await until("succeeded");
    expect(f.repo.retention.evictions(job.id)).toHaveLength(1);
    expect(f.repo.retention.eviction(plan.id)!.finishedAt).not.toBeNull();
    expect(f.repo.retention.events(movie.key).filter((event) => event.action === "evicted")).toHaveLength(1);
    if (checkpoint === "demand-superseded") {
      expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: "present" });
      expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
      expect(await fs.readFile(path.join(f.roots.viewRoot, ".podible-view.json"), "utf8")).toContain(movie.relativePath);
    } else {
      expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "evicted", actualPresence: "missing" });
      await expect(fs.lstat(movie.canonical)).rejects.toMatchObject({ code: "ENOENT" });
    }
    expect((await fs.stat(movie.seed)).size).toBe(5000);
  } finally { await runtime.stop(); }
}, 20_000);

test("pressure stops on an unknown or changed device and measures once across a lost final observation", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const other = await f.add(2,3);
  const job = f.repo.createJob({type:"retention_cleanup",maxAttempts:1});
  const observe = f.adapters.observeDisk!;
  let staged = false, removed = 0, changed = false, final = false;
  f.adapters.afterCheckpoint = async name => {
    if (name==="file-staged") staged = true;
    if (name==="file-unlinked") removed++;
  };
  f.adapters.observeDisk = async root => {
    expect(root).toBe(f.contentRoot);
    const disk = await observe(root);
    if (removed) return final ? {...disk,availableBytes:4096} : {...disk,device:"wrong"};
    if (!staged || final) return disk;
    return changed ? {...disk,device:"wrong"} : {...disk,state:"unknown",availableBytes:null};
  };
  const tick = () => operationDispatcher({...f.context,retentionAdapters:f.adapters})();
  const retry = async () => {
    await f.reopen();
    expect(f.repo.getJobStatus(job.id)).toBe("failed");
    f.repo.retryJob(job.id);
  };
  await expect(tick()).rejects.toThrow("Cannot measure free space");
  expect(staged).toBe(true);
  expect(removed).toBe(0);
  await retry();
  changed = true;
  await expect(tick()).rejects.toThrow("Cannot measure free space");
  expect(removed).toBe(0);
  await retry();
  changed = false;
  staged = false;
  await expect(tick()).rejects.toThrow("Cannot measure free space");
  expect(removed).toBe(1);
  expect(f.repo.retention.evictions(job.id)[0]?.finishedAt).toBeNull();
  await retry();
  final = true;
  expect(await tick()).toBe(true);
  expect(f.repo.getJobStatus(job.id)).toBe("succeeded");
  expect(removed).toBe(1);
  const plans = f.repo.retention.evictions(job.id);
  expect(plans).toHaveLength(1);
  expect(plans[0]!.result).toMatchObject({observedAvailableDeltaBytes:4096,attributedFreedBytes:null});
  expect(await fs.readFile(other.canonical)).toEqual(await fs.readFile(other.seed));
  expect((await fs.stat(movie.seed)).size).toBe(5000);
});

test.each(["canonical", "staged"])("movie eviction rejects a %s file reappearing during final disk observation", async kind => {
  await using f = await fixture();
  const movie = await f.add(1);
  const { evictionId, jobId } = await queueMovieEviction(f.repo, {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Final absence check",
  }, f.adapters);
  const staged = path.join(f.contentRoot, ".podible-retention", `${evictionId}-${movie.fileId}.mkv`);
  const destination = kind === "canonical" ? movie.canonical : staged;
  const original = await fs.readFile(movie.canonical);
  const foreign = Buffer.alloc(original.length, 99);
  const observe = f.adapters.observeDisk!;
  let unlinked = false, injected = false;
  f.adapters.afterCheckpoint = async name => {
    if (name === "file-unlinked") unlinked = true;
  };
  f.adapters.observeDisk = async directory => {
    const disk = await observe(directory);
    if (unlinked && !injected) {
      await fs.writeFile(destination, foreign, { flag: "wx" });
      injected = true;
    }
    return disk;
  };
  const [cleanup] = await Promise.allSettled([
    runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(jobId)!, f.adapters),
  ]);
  expect(injected).toBe(true);
  expect(await fs.readFile(destination)).toEqual(foreign);
  expect(await fs.readFile(movie.seed)).toEqual(original);
  const eviction = f.repo.retention.eviction(evictionId)!;
  expect({ cleanup: cleanup.status, finished: eviction.finishedAt !== null, result: eviction.result })
    .toEqual({ cleanup: "rejected", finished: false, result: null });
});

test("movie eviction cannot publish staging after lease loss at staging-initialized", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const { evictionId, jobId } = await queueMovieEviction(f.repo, {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Staging lease fence",
  }, f.adapters);
  const lost = new LostLease();
  f.adapters.afterCheckpoint = async name => {
    if (name === "staging-initialized") f.execution.assertActive = () => { throw lost; };
  };
  await expect(runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(jobId)!, f.adapters))
    .rejects.toBe(lost);
  await expect(fs.lstat(path.join(f.contentRoot, ".podible-retention"))).rejects.toMatchObject({ code: "ENOENT" });
  expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
  expect(f.repo.retention.eviction(evictionId)).toMatchObject({ finishedAt: null, result: null });
});

test.each(["bytes", "inode", "hardlink", "proof", "missing-proof", "mount", "seed"])("staged %s corruption is blocked without unlink or false completion", async (kind) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Corruption fence" }, f.adapters);
  f.adapters.afterCheckpoint = async (name) => { if (name === "file-staged") throw new Error("staged fixture interrupted"); };
  await expect(runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters)).rejects.toThrow("staged fixture interrupted");
  const staged = path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`);
  if (kind === "bytes") await fs.writeFile(staged, Buffer.alloc(5000, 99));
  if (kind === "inode") { const original = await fs.readFile(staged); await fs.rename(staged, `${staged}.original`); await fs.writeFile(staged, original); }
  if (kind === "hardlink") await fs.link(staged, path.join(f.root, "foreign-link.mkv"));
  if (kind === "proof") f.saved.set(`retention:${queued.evictionId}:proof:${movie.fileId}`, { sha256: "0".repeat(64) });
  if (kind === "missing-proof") f.saved.delete(`retention:${queued.evictionId}:proof:${movie.fileId}`);
  if (kind === "mount") await fs.writeFile(path.join(f.contentRoot, ".podible-content.json"), JSON.stringify({ id: randomUUID() }));
  if (kind === "seed") await fs.writeFile(movie.seed, Buffer.alloc(5000, 99));
  delete f.adapters.afterCheckpoint;
  await expect(runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters)).rejects.toThrow();
  expect((await fs.stat(staged)).size).toBe(5000);
  expect((await fs.stat(movie.seed)).size).toBe(5000);
  expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
  expect(f.repo.retention.get(movie.key)!.actualPresence).not.toBe("missing");
});

test("supersession never overwrites a new canonical file or restores corrupted staging", async () => {
  for (const kind of ["canonical", "staged"]) {
    await using f = await fixture(); const movie = await f.add(1);
    const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Restore conflict" }, f.adapters);
    const staged = path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`);
    f.adapters.afterCheckpoint = async (name) => {
      if (name !== "file-staged") return;
      await fs.writeFile(kind === "canonical" ? movie.canonical : staged, Buffer.alloc(5000, 99));
      f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    };
    await expect(runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters)).rejects.toThrow();
    expect((await fs.readFile(kind === "canonical" ? movie.canonical : staged))[0]).toBe(99);
    expect((await fs.stat(staged)).size).toBe(5000);
    expect(f.repo.retention.get(movie.key)!.desiredPresence).toBe("present");
    expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
  }
});

test.each(["staged replacement", "owner swap", "lost lease"])("movie supersession stops after file-restored-linked: %s", async kind => {
  await using f = await fixture();
  const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Recovery ownership",
  }, f.adapters);
  const directory = path.join(f.contentRoot, ".podible-retention");
  const staged = path.join(directory, `${queued.evictionId}-${movie.fileId}.mkv`);
  const marker = path.join(directory, ".owner.json");
  const original = await fs.stat(movie.canonical, { bigint: true });
  const bytes = await fs.readFile(movie.canonical);
  const foreign = Buffer.alloc(bytes.length, 99);
  const otherOwner = JSON.stringify({ contentId: randomUUID() });
  let injected = false;
  f.adapters.afterCheckpoint = async name => {
    if (name === "file-staged") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    if (name !== "file-restored-linked") return;
    if (kind === "staged replacement") {
      // Keep both original links intact while substituting a foreign inode at the staging name.
      await fs.rename(staged, staged + ".original");
      await fs.writeFile(staged, foreign, { flag: "wx" });
    } else if (kind === "owner swap") {
      await fs.writeFile(marker + ".new", otherOwner, { flag: "wx" });
      await fs.rename(marker + ".new", marker);
    } else {
      f.execution.assertActive = () => { throw new LostLease(); };
    }
    injected = true;
  };
  const [cleanup] = await Promise.allSettled([
    runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters),
  ]);
  expect(injected).toBe(true);
  const eviction = f.repo.retention.eviction(queued.evictionId)!;
  expect({
    cleanup: cleanup.status, staged: await Bun.file(staged).exists(),
    finished: eviction.finishedAt !== null, result: eviction.result,
  }).toEqual({ cleanup: "rejected", staged: true, finished: false, result: null });
  const linked = kind === "staged replacement" ? staged + ".original" : staged;
  for (const file of [movie.canonical, linked]) {
    expect(await fs.lstat(file, { bigint: true })).toMatchObject({ dev: original.dev, ino: original.ino, nlink: 2n });
    expect(await fs.readFile(file)).toEqual(bytes);
  }
  if (kind === "staged replacement") expect(await fs.readFile(staged)).toEqual(foreign);
  if (kind === "owner swap") expect(await fs.readFile(marker, "utf8")).toBe(otherOwner);
  expect(await fs.readFile(movie.seed)).toEqual(bytes);
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBeNull();
});

test.each(["unmarked", "wrong-owner", "symlink"])("foreign %s staging is never adopted or removed", async (kind) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Staging ownership" }, f.adapters);
  const staging = path.join(f.contentRoot, ".podible-retention");
  if (kind === "symlink") await fs.symlink(f.root, staging);
  else {
    await fs.mkdir(staging);
    if (kind === "wrong-owner") await fs.writeFile(path.join(staging, ".owner.json"), JSON.stringify({ contentId: randomUUID() }));
  }
  await expect(runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters)).rejects.toThrow();
  expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
  expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
  expect((await fs.lstat(staging)).isSymbolicLink()).toBe(kind === "symlink");
});

test.each([1, 2, 3, 4])("request immediately before filesystem fence %d prevents stale destructive intent", async (boundary) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Writer fence" }, f.adapters);
  const original = RetentionRepo.prototype.withEvictionFence;
  let calls = 0;
  const fence = spyOn(RetentionRepo.prototype, "withEvictionFence").mockImplementation(function <T>(this: RetentionRepo, id: string, effect: () => T): T {
    if (++calls === boundary) f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    return original.call(this, id, effect) as T;
  });
  try {
    await expect(runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters)).resolves.toBe("done");
    expect(calls).toBe(boundary);
    if (boundary === 4) {
      await expect(fs.stat(movie.canonical)).rejects.toMatchObject({ code: "ENOENT" });
      expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: "missing" });
    } else {
      expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
      expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: "present" });
    }
    expect(f.repo.retention.eviction(queued.evictionId)!.result).toMatchObject({ outcome: "superseded" });
  } finally { fence.mockRestore(); }
});

test("playback starting during final seed hashing is re-observed before unlink", async () => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Playback freshness" }, f.adapters);
  let staged = false;
  f.adapters.afterCheckpoint = async (name) => { if (name === "file-staged") staged = true; };
  const original = RetentionService.prototype.seedEvidence;
  const hashing = spyOn(RetentionService.prototype, "seedEvidence").mockImplementation(async function (this: RetentionService, targetId, root, objects) {
    const result = await original.call(this, targetId, root, objects);
    if (staged && objects.some((object) => object.sha256)) f.watches.get(1)!.activePlayback = "active";
    return result;
  });
  try {
    await expect(runRetentionCleanup({ ...f.context, execution: f.execution }, f.repo.getJob(queued.jobId)!, f.adapters)).rejects.toThrow("Fresh post-hash watch or playback");
    expect((await fs.stat(path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`))).size).toBe(5000);
    expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
    expect(f.repo.retention.get(movie.key)!.actualPresence).not.toBe("missing");
    expect((await fs.stat(movie.seed)).size).toBe(5000);
  } finally { hashing.mockRestore(); }
});

for (const checkpoint of ["file-staged", "file-unlinked"]) {
  test(`application movie cleanup resumes after ${checkpoint} without touching seed copies`, async () => {
    await using f = await fixture();
    const movie = await f.add(1);
    const files = [{ ...movie, bytes: await fs.readFile(movie.seed) }];
    const queued = await queueMovieEviction(f.repo, { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Restart test" }, f.adapters);
    const id = queued.jobId!;
    f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(id);
    const tick = (repo: BooksRepo) => operationDispatcher({ repo, getSettings: () => repo.getSettings(),
      retentionAdapters: f.adapters })();
    f.adapters.afterCheckpoint = async name => { if (name === checkpoint) throw new Error("interrupted"); };
    await expect(tick(f.repo)).rejects.toThrow("interrupted");
    expect(f.repo.getJob(id)?.status).toBe("failed");
    await f.reopen();
    const repo = f.repo;
    delete f.adapters.afterCheckpoint;
    repo.retryJob(id);
    expect(() => repo.markJobCancelled(id)).toThrow("Maintenance");
    await tick(repo);
    expect(repo.getJob(id)?.status).toBe("succeeded");
    for (const file of files) {
      expect(await Bun.file(file.canonical).exists()).toBe(false);
      expect(await fs.readFile(file.seed)).toEqual(file.bytes);
    }
  });
}
