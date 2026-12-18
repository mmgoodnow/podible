import { setJob, seedJob } from "../fixtures/jobs";
import { AttemptStore } from "@podible/lifecycle/store";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { processJob } from "../../src/worker/dispatcher";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";
import { upgradeInstallation } from "../../scripts/prepare-multipart";
import { openDatabase } from "../../src/db";
import { publishSharedVersion, requestSharedItem } from "../fixtures/shared-version";
import { BooksRepo } from "../../src/repo";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { reconcileTvView, tvRoots, tvViewEntries } from "../../src/tv/publication";
import { withdrawTvRequest } from "../../src/tv/service";
import { TvRetentionService, type TvRetentionAdapters } from "../../src/media/tv-retention";
import { tvRetentionAuditSchema, tvSeasonKey } from "../../src/media/tv-retention-types";
import { createTvRetentionPlexReader } from "../../src/media/tv-retention-plex";
import { testWorker } from "../fixtures/native-worker";
import { createTvRetentionRouter } from "../../src/rpc/tv-retention-router";
import { executeMethod } from "../../src/rpc/framework";
import type { RpcContext } from "../../src/rpc/shared";

const clientId = `transmission:${"b".repeat(8)}-${"b".repeat(4)}-${"b".repeat(4)}-${"b".repeat(4)}-${"b".repeat(12)}`;
const torrentHash = "a".repeat(40);
const catalog = { key: "tvdb:700", tvdbId: 700, tmdbId: 1700, title: "Whole Season", aliases: [], year: 2020, anime: false, relations: [],
  episodes: [1, 2, 3, 4].map((id) => ({ key: `tvdb:${7000 + id}`, title: `Episode ${id}`, airDate: "2020-01-01", runtimeMinutes: 24,
    numbering: [{ scheme: "tvdb:aired", season: id === 4 ? 2 : 1, episode: id === 4 ? 1 : id, absolute: null }],
    refs: [{ provider: "tvdb" as const, id: String(7000 + id), source: "fixture" }] })),
};

const jobWaitMs = 20_000;
const integrationTimeoutMs = jobWaitMs + 10_000;

async function fixture(options: { identicalMembers?: boolean; multi?: boolean; crossSeasonFile?: boolean } = {}) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-retention-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = new BooksRepo(db), settings = repo.ensureSettings();
  settings.tv.managedRoot = path.join(root, "tv"); settings.tv.plexViewPath = "/server/tv"; settings.tv.plexSectionId = "3";
  settings.movies.plexUrl = "http://plex.fixture.invalid"; settings.movies.plexToken = "private-plex-token"; repo.updateSettings(settings);
  const roots = tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath); await prepareVideoStorage(repo, roots.contentRoot);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "tv-retention", username: "admin", isAdmin: true });
  const request = repo.tv.request(user.id, catalog, defaultVideoQualityPolicy, catalog.episodes.slice(0, options.multi || options.crossSeasonFile ? 4 : 3).map((episode) => episode.key));
  const key = { namespace: "tv-target", id: String(request.targetId) };
  repo.retention.request(key, { expectedRevision: 0, reason: "Explicit complete season request" });
  const acquisition = repo.tv.startAcquisition(request.targetId, "initial", () => seedJob(repo, { type: "metadata_hydration", status: "succeeded" }).id, request.requestId).acquisition;
  const seedDir = path.join(settings.tv.managedRoot, "downloads", "season-pack"); await fs.mkdir(seedDir, { recursive: true });
  const files: { id: string; relativePath: string; sizeBytes: number; probe: Record<string, unknown>; episodeIds: number[];
    canonical: string; seed: string; name: string; bytes: Buffer<ArrayBuffer> }[] = [];
  const coverage = request.episodeIds.map(id => [id]);
  if (options.crossSeasonFile) coverage[2]!.push(...coverage.pop()!);
  for (const [index, episodeIds] of coverage.entries()) {
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`, canonical = path.join(roots.contentRoot, relativePath);
    const bytes = Buffer.alloc(8192, options.identicalMembers ? 65 : index + 65), name = `member-${index + 1}.mkv`, seed = path.join(seedDir, name);
    await fs.mkdir(path.dirname(canonical), { recursive: true }); await fs.writeFile(canonical, bytes); await fs.copyFile(canonical, seed);
    files.push({ id, relativePath, sizeBytes: bytes.length, probe: {}, episodeIds, canonical, seed, name, bytes });
  }
  repo.tv.bindDownload(acquisition.id, { clientId, nativeId: torrentHash }, { rootId: "tv", relativePath: "season-pack" }, "verified-season-pack");
  const versionId = repo.tv.recordVersion(acquisition.id, { identityVerified: true,
    source: { ref: { clientId, nativeId: torrentHash }, offerKey: "verified-season-pack" } },
    files.map(({ id, relativePath, sizeBytes, probe, episodeIds }) => ({ id, relativePath, sizeBytes, probe, episodeIds })));
  repo.tv.stagePublication(request.targetId, versionId, 0); repo.tv.promotePublication(request.targetId, versionId, 0); repo.tv.clearPublication(request.targetId, versionId);
  repo.tv.finishAcquisition(acquisition.id);
  // Plex cannot render a combined file across seasons. Audit the selected file directly.
  if (!options.crossSeasonFile) await reconcileTvView(repo.tv, roots);
  const views = options.crossSeasonFile ? [] : tvViewEntries(repo.tv, roots).map((entry) => path.join(roots.viewRoot, entry.relativePath));
  const old = new Date(Date.now() - 90 * 86_400_000).toISOString();
  db.query("UPDATE lifecycle_requests SET created_at=?").run(old); db.query("UPDATE retention_events SET created_at=?").run(old);
  const scope = { targetId: request.targetId, scheme: "tvdb:aired", seasonNumber: 1 };
  const requests: string[] = [], rpcCalls: string[] = [], logs: string[] = [];
  const playback: { active: boolean; unwatched: Set<string>; wrongIds: boolean } = { active: false, unwatched: new Set(), wrongIds: false };
  const page = (Metadata: unknown[]) => Response.json({ MediaContainer: { size: Metadata.length, offset: 0, totalSize: Metadata.length, Metadata } });
  const event = (ratingKey: string, id: number, accountID = "1") => ({ historyKey: `/status/sessions/history/${id}`, ratingKey, librarySectionID: "3", type: "episode", accountID, viewedAt: 1_700_000_000 });
  const watch = createTvRetentionPlexReader({ fetcher: (async (input, init) => {
    expect(init?.method).toBe("GET"); expect(new Headers(init?.headers).get("X-Plex-Token")).toBe("private-plex-token");
    const url = new URL(String(input)); requests.push(url.pathname);
    if (url.pathname === "/library/sections") return Response.json({ MediaContainer: { size: 1, Directory: [{ key: "3", type: "show" }] } });
    if (url.pathname === "/library/all") return page([{ ratingKey: "10", librarySectionID: "3", type: "show", guid: "plex://show/exact", Guid: [{ id: "tvdb://700" }] }]);
    if (url.pathname === "/library/metadata/10/allLeaves") return page([1, 2, 3].map((id) => ({ ratingKey: String(100 + id), grandparentRatingKey: "10", librarySectionID: "3",
      type: "episode", parentIndex: 1, index: id, Guid: [{ id: `tvdb://${playback.wrongIds ? 9900 + id : 7000 + id}` }] })));
    if (url.pathname === "/status/sessions/history/all") {
      const ratingKey = url.searchParams.get("metadataItemID");
      return ratingKey ? page(playback.unwatched.has(ratingKey) ? [] : [event(ratingKey, Number(ratingKey) + 1000)]) : page([event("101", 1001), event("102", 1002, "2")]);
    }
    if (url.pathname === "/status/sessions") return Response.json({ MediaContainer: { size: playback.active ? 1 : 0,
      Metadata: playback.active ? [{ type: "episode", ratingKey: "101", grandparentRatingKey: "10", Guid: [{ id: "tvdb://7001" }] }] : [] } });
    throw new Error("Unexpected Plex route");
  }) as typeof fetch });
  const engine = { label: "Podible TV", complete: true, seconds: 0, hash: torrentHash };
  const adapters: TvRetentionAdapters = {
    membership: async () => ({ complete: true, fullyAired: true, workKey: catalog.key, source: "fixture:complete-season",
      episodeKeys: catalog.episodes.slice(0, 3).map((episode) => episode.key) }),
    watchHistory: watch, reclaimableAllocation: async (file) => file.allocatedBytes,
    transmission: { clientId, rpc: { async call(method, args) {
      rpcCalls.push(method); expect(method).toBe("torrent-get"); expect(args?.ids).toEqual([torrentHash]); expect(args?.fields).not.toContain("addedDate");
      return { torrents: [{ hashString: engine.hash, downloadDir: seedDir, labels: [engine.label],
        files: files.map((file) => ({ name: file.name, length: file.sizeBytes, bytesCompleted: engine.complete ? file.sizeBytes : 0 })),
        leftUntilDone: engine.complete ? 0 : 1, secondsSeeding: engine.seconds, error: 0, status: 6 }] };
    } } },
  };
  const service = () => new TvRetentionService(repo, adapters);
  let runtime: Awaited<ReturnType<typeof testWorker>> | undefined;
  const start = async () => runtime = await testWorker({ repo, getSettings: () => repo.getSettings(), tvRetentionAdapters: adapters,
    onLog: (message) => { logs.push(message); } });
  const stop = async () => { await runtime?.stop(); runtime = undefined; };
  const queue = async (operationId = randomUUID()) => {
    const preview = await service().audit(scope);
    expect(preview.blockers).toEqual([]); expect(preview.executionBlockers).toEqual([]); expect(preview.eligible).toBe(true);
    return service().evict({ ...scope, expectedRevision: preview.revision, operationId, reason: "Explicit whole-season fixture eviction" });
  };
  const wait = async (jobId: number, expected: "succeeded" | "failed") => {
    if (!runtime) throw new Error("Start the TV retention runtime before waiting for a job");
    const deadline = performance.now() + jobWaitMs;
    for (;;) {
      await runtime.reconcile();
      const job = repo.getJob(jobId);
      if (job?.status === expected) return;
      if (!job || job.status === "succeeded" || job.status === "failed" || job.status === "cancelled" || performance.now() >= deadline) {
        const runId = repo.getJobExecution(jobId)?.run_id;
        const run = runId ? repo.operations.get(runId) : undefined;
        throw new Error(`TV retention job ${jobId}: expected ${expected}, got ${job?.status ?? "missing"}; ` +
          `error=${job?.error ?? "none"}; operation=${run?.status ?? "missing"}`);
      }
      await Bun.sleep(10);
    }
  };
  return { root, db, repo, settings, roots, user, request, key, files, views, scope, adapters, engine, playback, rpcCalls, requests, logs, service, queue, start, stop, wait,
    async [Symbol.asyncDispose]() { await stop(); db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}
const codes = (result: { blockers: { code: string }[] }) => result.blockers.map((blocker) => blocker.code);

test("a lost TV cleanup enqueue reply cannot spend a second volume's budget on retry", async () => {
  await using f = await fixture();
  let reads = 0;
  f.adapters.observeDisk = async root => {
    reads++;
    const disk = await observeRetentionDisk(root);
    return {...disk, availableBytes:1};
  };
  const ctx = {repo:f.repo,getSettings:()=>f.repo.getSettings(),tvRetentionAdapters:f.adapters,onLog(){}};
  const parent = f.repo.createJob({type:"retention_cleanup",maxAttempts:1});
  const interrupted = operationDispatcher(ctx,{async processJob(scope,job) {
    expect(job.id).toBe(parent.id);
    await processJob(scope,job);
    throw new Error("Lost cleanup acknowledgment");
  }});
  await expect(interrupted()).rejects.toThrow("Lost cleanup acknowledgment");
  const [child] = f.repo.listJobsByType("tv_retention_cleanup");
  expect(child).toBeDefined();
  const tick = operationDispatcher(ctx);
  expect(await tick()).toBe(true);
  expect(f.repo.getJobStatus(child!.id)).toBe("succeeded");
  const eviction = f.repo.tvRetention.eviction(JSON.parse(child!.payload_json!).evictionId);
  expect(eviction?.result).toMatchObject({observedAvailableDeltaBytes:0,attributedFreedBytes:null});
  f.repo.retryJob(parent.id);
  reads = 0;
  expect(await tick()).toBe(true);
  expect(f.repo.getJobStatus(parent.id)).toBe("succeeded");
  expect(reads).toBe(0);
  expect(f.repo.listJobsByType("tv_retention_cleanup")).toHaveLength(1);
});

test.each(["queued","finished"])("the shared removal journal preserves a %s season and its exact episode links", async phase => {
  await using f = await fixture();
  const queued = await f.queue();
  const tick = operationDispatcher({repo:f.repo,getSettings:()=>f.repo.getSettings(),tvRetentionAdapters:f.adapters,onLog(){}});
  if (phase==="finished") expect(await tick()).toBe(true);
  const id = queued.evictionId!;
  const expected = f.repo.tvRetention.eviction(id)!;
  const links = () => f.db.query("SELECT * FROM tv_episode_absences ORDER BY episode_id").values();
  const original = links();
  expect(original).toHaveLength(3);
  // Recreate the previous installation around a real, immutable plan.
  f.db.exec(`DROP INDEX retention_tv_job;
    CREATE TABLE tv_retention_evictions AS
      SELECT id,plan_json ->> '$.scope.targetId' target_id,plan_json ->> '$.commandHash' command_hash,
        plan_json,job_id,created_at,finished_at,result_json FROM retention_evictions;
    CREATE UNIQUE INDEX prior_plan ON tv_retention_evictions(id);
    CREATE TEMP TABLE old_links AS SELECT * FROM tv_episode_absences;
    DROP TABLE tv_episode_absences;
    CREATE TABLE tv_episode_absences(target_id INTEGER,episode_id INTEGER,
      eviction_id TEXT REFERENCES tv_retention_evictions(id),PRIMARY KEY(target_id,episode_id));
    INSERT INTO tv_episode_absences SELECT * FROM old_links;
    DELETE FROM retention_evictions;
    UPDATE lifecycle_installation SET revision=36;
    UPDATE tv_retention_evictions SET command_hash='wrong'`);
  expect(()=>upgradeInstallation(f.db)).toThrow("Inconsistent TV cleanup identity");
  expect(links()).toEqual(original);
  expect(f.db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[36]]);
  f.db.run("UPDATE tv_retention_evictions SET command_hash=?",[expected.plan.commandHash]);
  upgradeInstallation(f.db);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(links()).toEqual(original);
  expect(f.repo.tvRetention.eviction(id)).toEqual(expected);
  expect(f.repo.retention.unfinishedOn(expected.plan.device)).toBe(phase==="queued");
  if (phase==="queued") expect(await tick()).toBe(true);
  expect(f.repo.getJobStatus(queued.jobId!)).toBe("succeeded");
  expect(f.repo.retention.unfinishedOn(expected.plan.device)).toBe(false);
  expect(await tick()).toBe(false);
});

test("whole-season audit uses exact global episode history and real independent seed bytes without writing", async () => {
  await using f = await fixture(); const changes = f.db.query("SELECT total_changes() AS n").get();
  const result = await f.service().audit(f.scope);
  expect(tvRetentionAuditSchema.parse(result)).toEqual(result);
  expect(result.blockers).toEqual([]); expect(result.executionBlockers).toEqual([]); expect(result.eligible).toBe(true);
  expect(result.watch.episodes).toHaveLength(3); expect(result.watch.coverage).toBe("global-all-users");
  expect(result.seeding.state).toBe("verified-independent-seed-store"); expect(result.seeding.obligations[0]!.verifiedSecondsSeeded).toBe(0);
  expect(result.planReclaimableBytes).toBeGreaterThan(0); expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(changes);
  expect(JSON.stringify(result)).not.toContain("private-plex-token"); expect(f.rpcCalls.every((method) => method === "torrent-get")).toBe(true);
});

test("TV cleanup ignores completed history but guards a returning job", async () => {
  await using f = await fixture();
  const jobId = f.db.transaction(() => {
    let last = 0;
    for (let i = 0; i < 105; i++) {
      const { acquisition } = f.repo.tv.startAcquisition(f.scope.targetId, "initial", () =>
        last = seedJob(f.repo, { type: "metadata_hydration", status: "succeeded" }).id, f.request.requestId);
      f.repo.tv.finishAcquisition(acquisition.id);
    }
    return last;
  })();
  const queued = await f.queue();
  f.repo.tvRetention.assert(queued.evictionId!);
  setJob(f.repo, jobId, { status: "queued" });
  expect(() => f.repo.tvRetention.assert(queued.evictionId!)).toThrow(/acquisition/);
});

test("TV pressure and eviction work without compatibility views and reject an unmapped active episode", async () => {
  await using f = await fixture();
  expect(f.db.query(`SELECT name FROM sqlite_schema
    WHERE name IN ('movie_targets','tv_targets','tv_active_episodes')`).all()).toEqual([]);
  expect(f.repo.tvRetention.pressureCandidates(0, 0).scopes).toEqual([f.scope]);
  const queued = await f.queue();
  f.repo.tvRetention.assert(queued.evictionId!);
  const item = `tv:${f.scope.targetId}:${f.request.episodeIds[0]}`;
  f.db.run("INSERT INTO lifecycle_versions(id,created_at) VALUES('tv:999',datetime('now'))");
  f.db.run("INSERT INTO lifecycle_version_items(version_id,item_id) VALUES('tv:999',?)", [item]);
  f.db.run("INSERT INTO lifecycle_publications(item_id,version_id,status) VALUES(?,'tv:999','active')", [item]);
  let ran = false;
  expect(() => f.repo.tvRetention.withFence(queued.evictionId!, () => { ran = true; })).toThrow(/publication links/i);
  expect(ran).toBe(false);
});

test("TV cleanup rechecks file membership after queuing", async () => {
  await using f = await fixture();
  const queued = await f.queue();
  f.repo.tvRetention.assert(queued.evictionId!);
  f.db.run("UPDATE lifecycle_versions SET file_manifest=NULL WHERE id='tv:1'");
  expect(() => f.repo.tvRetention.assert(queued.evictionId!)).toThrow(/membership is incomplete/);
});

test("season retention blocks incomplete file storage without inspecting another season's paths", async () => {
  await using f = await fixture({ multi: true });
  const audit = () => f.service().audit(f.scope);
  f.db.run("UPDATE lifecycle_files SET path='outside-season' WHERE id=?", ["managed:" + f.files[3]!.id]);
  const before = await audit();
  expect(before.eligible).toBe(true);
  expect(before.files).toHaveLength(3);
  f.db.exec("PRAGMA foreign_keys=OFF");
  f.db.run("DELETE FROM lifecycle_files WHERE id=?", ["managed:" + f.files[0]!.id]);
  const after = await audit();
  expect(after.eligible).toBe(false);
  expect(codes(after)).toContain("inventory-or-evidence-unverified");
});

test("fresh shared demand reverses a queued season cleanup", async () => {
  await using f = await fixture();
  const queued = await f.queue();
  requestSharedItem(f.db, `tv:${f.scope.targetId}:${f.request.episodeIds[0]}`);
  await f.start();
  await f.wait(queued.jobId!, "succeeded");
  expect(f.repo.tvRetention.eviction(queued.evictionId!)!.result).toMatchObject({ outcome: "superseded" });
  for (const file of f.files) expect(await fs.readFile(file.canonical)).toEqual(file.bytes);
}, integrationTimeoutMs);

for (const added of [1, 2]) test(`extending an old Seerr request for season ${added} checks grace by episode`, async () => {
  await using f = await fixture();
  const request = { userId: f.user.id, entry: catalog, policy: defaultVideoQualityPolicy,
    origin: { instance: "fixture", externalRequestId: 7, source: {} } };
  const old = f.repo.tv.requestApproved({ ...request, episodeKeys: [added === 1 ? "tvdb:7004" : "tvdb:7001"] });
  f.db.run("UPDATE lifecycle_requests SET created_at='2020-01-01' WHERE id='tv:' || ?", [old.requestId]);
  expect((await f.service().audit(f.scope)).eligible).toBe(true);
  f.repo.tv.requestApproved({ ...request, episodeKeys: ["tvdb:7004","tvdb:7001"] });
  const seasonOne = await f.service().audit(f.scope);
  if (added === 1) expect(codes(seasonOne)).toContain("fresh-or-unknown-request");
  else expect(seasonOne.eligible).toBe(true);
  expect(f.repo.tv.requestById(old.requestId)?.created_at).toBe("2020-01-01");
});

test("TV cleanup protects the view while a library rebuild is queued", async () => {
  await using f = await fixture();
  const queued = await f.queue();
  const rebuild = f.repo.createJob({ type: "tv_reconcile" });
  expect(() => f.repo.tvRetention.assert(queued.evictionId!)).toThrow(/library/);
  setJob(f.repo, rebuild.id, { status: "succeeded" });
  f.repo.tvRetention.assert(queued.evictionId!);
});

test("TV cleanup distinguishes terminal failure from a real retry", async () => {
  await using f = await fixture();
  const { acquisition } = f.repo.tv.startAcquisition(f.scope.targetId, "recovery", () =>
    seedJob(f.repo, { type: "metadata_hydration", status: "failed" }).id, f.request.requestId);
  expect(acquisition.finished_at).toBeNull();
  const queued = await f.queue();
  f.repo.retryJob(acquisition.job_id!);
  expect(() => f.repo.tvRetention.assert(queued.evictionId!)).toThrow(/acquisition/);
});

test("TV cleanup ignores evidence-only membership until reserved", async () => {
  await using f = await fixture();
  const attempts = new AttemptStore(f.db);
  const item = `tv:${f.scope.targetId}:${f.request.episodeIds[0]}`;
  attempts.start({ id: "independent", reason: "repair", createdAt: new Date().toISOString(), itemIds: [] });
  attempts.cover("independent", [item], "evidence");
  const queued = await f.queue();
  attempts.reserve("independent", [item]);
  expect(() => f.repo.tvRetention.assert(queued.evictionId!)).toThrow(/acquisition/);
});

test("TV cleanup protects a shared item without an attempt key", async () => {
  await using f = await fixture();
  const queued = await f.queue();
  new AttemptStore(f.db).start({ id: "independent", reason: "repair", createdAt: new Date().toISOString(),
    itemIds: [`tv:${f.scope.targetId}:${f.request.episodeIds[0]}`] });
  expect(() => f.repo.tvRetention.assert(queued.evictionId!)).toThrow(/acquisition/);
});

for (const late of [false, true]) test(`TV cleanup protects an unprojected version (late=${late})`, async () => {
  await using f = await fixture();
  expect((await f.service().audit(f.scope)).eligible).toBe(true);
  const queued = late && await f.queue();
  publishSharedVersion(f.db, f.files[0]!.id);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  if (queued) expect(() => f.repo.tvRetention.assert(queued.evictionId!)).toThrow(/shared/);
  else expect((await f.service().audit(f.scope)).eligible).toBe(false);
  for (const file of f.files) expect(await fs.readFile(file.canonical)).toEqual(file.bytes);
});

test("a change to the retention reserve invalidates a queued TV eviction plan", async () => {
  await using f = await fixture();
  const queued = await f.queue();
  const settings = f.repo.readSettings()!;
  settings.retention.minimumFreeBytes += 1024 ** 3;
  f.repo.updateSettings(settings);
  expect(() => f.repo.tvRetention.assert(queued.evictionId!)).toThrow("TV retention configuration changed");
  for (const file of f.files) expect(await fs.readFile(file.canonical)).toEqual(file.bytes);
});

test("season cleanup preserves another season in the same request, version and seed store", async () => {
  await using f = await fixture({ multi: true });
  const { repo, request, scope } = f;
  const check = (absent: boolean) => {
    const store = repo.itemJobs.store;
    for (const [n, episode] of request.episodeIds.entries())
      expect(store.item(`tv:${scope.targetId}:${episode}`)).toMatchObject({ claims: 1, evicted: absent && n < 3 });
  };
  check(false);
  const survivor = f.files[3]!;
  const link = tvViewEntries(repo.tv, f.roots).find(entry => entry.contentPath === survivor.canonical)!;
  expect(repo.tvRetention.pressureCandidates(0, 0).scopes.map(row => row.seasonNumber)).toEqual([1, 2]);
  expect(repo.tvRetention.pressureCandidates(scope.targetId, 1).scopes.map(row => row.seasonNumber)).toEqual([2]);
  const queued = await f.queue();
  expect(repo.tvRetention.eviction(queued.evictionId!)!.plan.views).toHaveLength(3);
  check(true);
  await operationDispatcher({ repo, getSettings: () => repo.getSettings(), tvRetentionAdapters: f.adapters })();
  expect(repo.getJob(queued.jobId!)?.status).toBe("succeeded");
  await reconcileTvView(repo.tv, f.roots);
  expect(await fs.readFile(path.join(f.roots.viewRoot, link.relativePath))).toEqual(survivor.bytes);
  expect(repo.tv.activeEpisodes(scope.targetId).map(row => row.episode_id)).toEqual(survivor.episodeIds);
  for (const file of f.files) expect(await fs.readFile(file.seed)).toEqual(file.bytes);
  for (const file of f.files.slice(0, 3)) await expect(fs.lstat(file.canonical)).rejects.toMatchObject({ code: "ENOENT" });
  expect(repo.tv.requestedEpisodeIds(request.requestId)).toEqual(request.episodeIds);
  expect(repo.tv.requestCards(f.user.id)[0]).toMatchObject({ requestedEpisodes: 1, availableEpisodes: 1, evicted: 0 });
  expect(repo.tv.requestedEpisodeKeys(catalog.episodes.map(ep => ep.key))).toEqual(new Set([catalog.episodes[3]!.key]));
  repo.tvRetention.restoreDemand(scope.targetId, survivor.episodeIds);
  check(true);
  expect(repo.tv.missingEpisodes(request.requestId)).toEqual([]);
  expect(repo.tv.feedInventory(false).get(scope.targetId)!.demand[0]!.episodeIds).toEqual(survivor.episodeIds);
  expect(() => repo.tv.startAcquisition(scope.targetId, "initial", () => 1, request.requestId, [request.episodeIds[0]!])).toThrow("outside");
  const next = { ...catalog.episodes[3]!, key: "tvdb:7005", numbering: [{ scheme: "tvdb:aired", season: 2, episode: 2, absolute: null }],
    refs: [{ provider: "tvdb" as const, id: "7005", source: "fixture" }] };
  repo.tv.request(f.user.id, { ...catalog, episodes: [...catalog.episodes, next] }, defaultVideoQualityPolicy, [next.key]);
  expect(repo.tv.missingEpisodes(request.requestId).map(ep => ep.key)).toEqual([next.key]);
  repo.tvRetention.restoreDemand(scope.targetId, request.episodeIds.slice(0, 3));
  check(false);
  expect(repo.tv.missingEpisodes(request.requestId).map(ep => ep.key)).toEqual([...catalog.episodes.slice(0, 3).map(ep => ep.key), next.key]);
}, integrationTimeoutMs);

for (const mode of ["watched-subset", "wrong-episode-ids", "playback", "bad-seed-label", "wrong-seed-hash", "incomplete-seed", "corrupt-seed", "hash-budget", "loss", "missing-mount", "partial-request", "cross-season-file"] as const) {
  test(`whole-season removal blocks ${mode} without changing requests, selection or bytes`, async () => {
    await using f = await fixture({ crossSeasonFile: mode === "cross-season-file" });
    if (mode === "watched-subset") f.playback.unwatched.add("103");
    if (mode === "wrong-episode-ids") f.playback.wrongIds = true;
    if (mode === "playback") f.playback.active = true;
    if (mode === "bad-seed-label") f.engine.label = "Podible TV foreign";
    if (mode === "wrong-seed-hash") f.engine.hash = "c".repeat(40);
    if (mode === "incomplete-seed") f.engine.complete = false;
    if (mode === "corrupt-seed") await fs.writeFile(f.files[0]!.seed, Buffer.alloc(8192, 90));
    if (mode === "hash-budget") f.adapters.maxHashBytes = 0;
    if (mode === "loss") f.db.query("INSERT INTO media_content_losses(file_id,namespace,target_id,operation_id,observed_at) VALUES(?,'tv-target',?,?,?)")
      .run(f.files[0]!.id, f.scope.targetId, randomUUID(), new Date().toISOString());
    if (mode === "missing-mount") await fs.unlink(path.join(f.roots.contentRoot, ".podible-content.json"));
    if (mode === "partial-request") f.db.run("DELETE FROM lifecycle_request_items WHERE id=? AND item_id=?",
      ["tv:" + f.request.requestId, `tv:${f.scope.targetId}:${f.request.episodeIds[2]}`]);
    const selected = f.repo.tv.activeEpisodes(f.scope.targetId), before = f.repo.retention.get(f.key), result = await f.service().audit(f.scope);
    expect(result.eligible).toBe(false);
    const evicted = await f.service().evict({ ...f.scope, operationId: randomUUID(), expectedRevision: result.revision, reason: "Must be blocked" });
    expect(evicted.status).toBe("blocked"); expect(f.repo.tv.activeEpisodes(f.scope.targetId)).toEqual(selected); expect(f.repo.retention.get(f.key)).toEqual(before);
    expect(f.repo.listJobsByType("tv_retention_cleanup")).toHaveLength(0);
    for (const file of f.files) expect(await fs.readFile(file.canonical)).toEqual(file.bytes);
    if (mode === "watched-subset") expect(codes(result)).toContain("whole-season-watch-unverified");
    if (mode === "partial-request") expect(codes(result)).toContain("partial-or-absent-season-demand");
    if (mode === "loss") expect(codes(result)).toContain("content-loss");
    if (mode === "cross-season-file") expect(codes(result)).toContain("cross-season-file");
  });
}

test("durable TV queue rolls back intent, selection, job/outbox and plan atomically, then exact retry deduplicates", async () => {
  await using f = await fixture(); await f.start(); await f.stop();
  const preview = await f.service().audit(f.scope), selected = f.repo.tv.activeEpisodes(f.scope.targetId), intent = f.repo.retention.get(f.key);
  const command = { ...f.scope, expectedRevision: preview.revision, operationId: randomUUID(), reason: "Atomic fixture eviction" };
  f.db.exec("CREATE TRIGGER reject_tv_eviction BEFORE INSERT ON job_executions BEGIN SELECT RAISE(ABORT,'injected TV outbox outage'); END");
  await expect(f.service().evict(command)).rejects.toThrow("injected TV outbox outage");
  expect(f.repo.tv.activeEpisodes(f.scope.targetId)).toEqual(selected); expect(f.repo.retention.get(f.key)).toEqual(intent);
  expect(f.repo.tvRetention.eviction(command.operationId)).toBeNull(); expect(f.repo.listJobsByType("tv_retention_cleanup")).toHaveLength(0);
  f.db.exec("DROP TRIGGER reject_tv_eviction");
  const queued = await f.service().evict(command);
  expect(queued.status).toBe("queued"); expect(await f.service().evict(command)).toEqual(queued);
  expect(f.repo.listJobsByType("tv_retention_cleanup")).toHaveLength(1); expect(f.repo.pendingJobs()).toHaveLength(1);
  expect(f.repo.retention.get(f.key)!.desiredPresence).toBe("present");
  expect(f.repo.retention.get(preview.key)!.desiredPresence).toBe("evicted"); expect(f.repo.tv.activeEpisodes(f.scope.targetId)).toEqual([]);
});

for (const checkpoint of ["audit-complete", "queue-file-inspected"] as const) {
  for (const change of ["re-request", "another-season"] as const) {
    test(`${change} after ${checkpoint} cannot be blessed by fresh queue revisions`, async () => {
      await using f = await fixture();
      const preview = await f.service().audit(f.scope), selection = f.repo.tv.activeEpisodes(f.scope.targetId);
      let changed = false, desiredRevision = f.repo.retention.get(f.key)!.revision;
      f.adapters.afterCheckpoint = (name) => {
        if (name !== checkpoint || changed) return;
        changed = true;
        if (change === "re-request") desiredRevision = f.repo.retention.request(f.key, {
          expectedRevision: desiredRevision, reason: "Explicit re-request while eviction was preparing" }).revision;
        else f.repo.tv.request(f.user.id, catalog, defaultVideoQualityPolicy, [catalog.episodes[3]!.key]);
      };
      const result = await f.service().evict({ ...f.scope, expectedRevision: preview.revision, operationId: randomUUID(), reason: "Stale audit must not retire new demand" });
      expect(changed).toBe(true); expect(result.status).toBe("blocked"); expect(result.blockers.map((blocker) => blocker.code)).toContain("stale-revision");
      expect(f.repo.retention.get(f.key)).toMatchObject({ desiredPresence: "present", revision: desiredRevision });
      expect(f.repo.tv.activeEpisodes(f.scope.targetId)).toEqual(selection); expect(f.repo.listJobsByType("tv_retention_cleanup")).toHaveLength(0);
      for (const file of f.files) expect(await fs.readFile(file.canonical)).toEqual(file.bytes);
    });
  }
}

test("SQLite hashes only the current file's exact seed members: linear bytes, not whole-season rehashes per file", async () => {
  await using f = await fixture(); const bytes = new Map<string, number>(); let reads = 0;
  f.adapters.onHashBytes = (file, count) => { bytes.set(file, (bytes.get(file) ?? 0) + count); reads++; };
  await f.start(); const queued = await f.queue(); bytes.clear(); reads = 0;
  await f.wait(queued.jobId!, "succeeded");
  const size = f.files.reduce((sum, file) => sum + file.sizeBytes, 0);
  expect([...bytes.values()].reduce((sum, count) => sum + count, 0)).toBe(size * 4);
  expect(reads).toBe(f.files.length * 4);
  for (const file of f.files) { expect(bytes.get(file.seed)).toBe(file.sizeBytes * 2); expect(bytes.get(file.canonical)).toBe(file.sizeBytes); }
}, integrationTimeoutMs);

test("identical-sized identical-byte pack members still persist only one exact seed mapping per object/binding", async () => {
  await using f = await fixture({ identicalMembers: true }); let bytes = 0;
  f.adapters.onHashBytes = (_file, count) => { bytes += count; };
  await f.start(); const queued = await f.queue(); bytes = 0;
  expect(f.repo.tvRetention.eviction(queued.evictionId!)!.plan.seedProofs).toHaveLength(f.files.length);
  await f.wait(queued.jobId!, "succeeded");
  expect(bytes).toBe(f.files.reduce((sum, file) => sum + file.sizeBytes, 0) * 4);
}, integrationTimeoutMs);

test("SQLite removes the complete single-season target while retaining requests, seed bytes and registrations", async () => {
  await using f = await fixture();
  await f.start();
  const queued = await f.queue(); expect(queued.status).toBe("queued");
  await f.wait(queued.jobId!, "succeeded");
  const record = f.repo.tvRetention.eviction(queued.evictionId!)!;
  expect(record.finishedAt).not.toBeNull(); expect(record.result).toMatchObject({ outcome: "evicted", attributedFreedBytes: null });
  expect((record.result as { verifiedAbsentFileIds: string[] }).verifiedAbsentFileIds.sort()).toEqual(f.files.map((file) => file.id).sort());
  expect(f.repo.tv.requestById(f.request.requestId)).toMatchObject({ id: f.request.requestId, withdrawn_at: null });
  expect(f.repo.retention.get({ namespace: "tv-season", id: `${f.scope.targetId}:tvdb:aired:1` })).toMatchObject({ desiredPresence: "evicted", actualPresence: "missing" });
  for (const file of f.files) { await expect(fs.lstat(file.canonical)).rejects.toMatchObject({ code: "ENOENT" }); expect(await fs.readFile(file.seed)).toEqual(file.bytes); }
  for (const view of f.views) await expect(fs.lstat(view)).rejects.toMatchObject({ code: "ENOENT" });
  expect(f.repo.tv.downloads(f.scope.targetId)).toHaveLength(1); expect(f.rpcCalls.every((method) => method === "torrent-get")).toBe(true);
  expect(f.logs.join("\n")).not.toContain("private-plex-token");
}, integrationTimeoutMs);

for (const checkpoint of ["view-retired", "staging-created", "file-staged", "file-unlinked"] as const) {
  test(`SQLite restart resumes whole-season eviction after ${checkpoint} with original durable proofs`, async () => {
    await using f = await fixture(); let interrupted = false;
    f.adapters.afterCheckpoint = (name) => { if (name === checkpoint && !interrupted) { interrupted = true; throw new Error("Injected TV retention interruption"); } };
    const runtime = await f.start(), queued = await f.queue();
    f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(queued.jobId!);
    await f.wait(queued.jobId!, "failed"); expect(interrupted).toBe(true);
    const runId = f.repo.getJobExecution(queued.jobId!)!.run_id;
    expect(f.repo.operations.get(runId)?.state_json).toBeTruthy();
    await f.stop(); delete f.adapters.afterCheckpoint; await f.start(); f.repo.retryJob(queued.jobId!);
    await f.wait(queued.jobId!, "succeeded");
    expect(f.repo.getJobExecution(queued.jobId!)!.run_id).toBe(runId); expect(f.repo.tvRetention.eviction(queued.evictionId!)!.finishedAt).not.toBeNull();
    for (const file of f.files) { await expect(fs.lstat(file.canonical)).rejects.toMatchObject({ code: "ENOENT" }); expect(await fs.readFile(file.seed)).toEqual(file.bytes); }
    expect(f.repo.listJobsByType("tv_retention_cleanup")).toHaveLength(1);
  }, integrationTimeoutMs + jobWaitMs);
}

for (const checkpoint of ["file-staged", "file-unlinked"] as const) {
  test(`new demand after ${checkpoint} supersedes eviction and restores every surviving healthy episode`, async () => {
    await using f = await fixture(); let requested = false;
    f.adapters.afterCheckpoint = (name) => { if (name === checkpoint && !requested) {
      requested = true;
      f.repo.tvRetention.restoreDemand(f.scope.targetId, f.request.episodeIds);
    } };
    await f.start(); const queued = await f.queue(); await f.wait(queued.jobId!, "succeeded");
    expect(requested).toBe(true); expect(f.repo.tvRetention.eviction(queued.evictionId!)!.result).toMatchObject({ outcome: "superseded" });
    expect(f.repo.retention.get(f.key)!.desiredPresence).toBe("present");
    expect(f.repo.tv.missingEpisodes(f.request.requestId)).toHaveLength(checkpoint === "file-unlinked" ? 1 : 0);
    for (const file of f.files) expect(await fs.readFile(file.seed)).toEqual(file.bytes);
  }, integrationTimeoutMs);
}

test("TV restoration repairs only the superseded season, not an unverified episode in another season", async () => {
  await using f = await fixture({ multi: true });
  const { repo, roots, scope } = f;
  const views = tvViewEntries(repo.tv, roots);
  const other = f.files[3]!;
  const link = views.find(entry => entry.contentPath === other.canonical)!;
  const otherView = path.join(roots.viewRoot, link.relativePath);
  const queued = await f.queue();
  let requested = false;
  f.adapters.afterCheckpoint = async name => {
    if (name !== "file-staged" || requested) return;
    expect(await fs.realpath(otherView)).toBe(other.canonical);
    await fs.unlink(otherView);
    await fs.truncate(other.canonical, 1);
    repo.tvRetention.restoreDemand(scope.targetId, f.request.episodeIds.slice(0, 3));
    requested = true;
  };
  await operationDispatcher({ repo, getSettings: () => repo.getSettings(), tvRetentionAdapters: f.adapters })();
  expect(requested).toBe(true);
  expect(repo.getJobStatus(queued.jobId!)).toBe("succeeded");
  expect(repo.tvRetention.eviction(queued.evictionId!)!.result).toMatchObject({ outcome: "superseded" });
  expect(repo.tv.activeEpisodes(scope.targetId).map(row => row.episode_id)).toContain(other.episodeIds[0]!);
  const restored = views.filter(entry => entry !== link);
  expect(restored).toHaveLength(3);
  for (const entry of restored) expect(await fs.realpath(path.join(roots.viewRoot, entry.relativePath))).toBe(entry.contentPath);
  await expect(fs.lstat(otherView)).rejects.toMatchObject({ code: "ENOENT" });
  expect((await fs.stat(other.canonical)).size).toBe(1);
  expect(await fs.readFile(other.seed)).toEqual(other.bytes);
}, integrationTimeoutMs);

test.each(["settings drift", "retry with replaced bytes", "retry with intact bytes"])(
  "TV restoration after returning demand: %s", async scenario => {
    await using f = await fixture();
    const views = tvViewEntries(f.repo.tv, f.roots);
    const queued = await f.queue();
    const jobId = queued.jobId!;
    f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [jobId]);
    const eviction = () => f.repo.tvRetention.eviction(queued.evictionId!)!;
    const file = f.files.find(entry => entry.id === eviction().plan.files[0]!.id)!;
    const view = path.join(f.roots.viewRoot, views.find(entry => entry.contentPath === file.canonical)!.relativePath);
    const tick = (repo: BooksRepo) => operationDispatcher({ repo, getSettings: () => repo.getSettings(),
      tvRetentionAdapters: f.adapters })();
    let requested = false, interrupted = false;
    f.adapters.afterCheckpoint = name => {
      if (name === "file-staged" && !requested) {
        requested = true;
        f.repo.tvRetention.restoreDemand(f.scope.targetId, f.request.episodeIds);
        if (scenario === "settings drift") {
          const settings = f.repo.readSettings()!;
          settings.polling.rtorrentMs += 1000;
          f.repo.updateSettings(settings);
        }
      }
      if (name === "demand-superseded" && scenario !== "settings drift") {
        interrupted = true;
        throw new Error("Interrupted before TV view repair");
      }
    };
    if (scenario === "settings drift") {
      await tick(f.repo);
    } else {
      await expect(tick(f.repo)).rejects.toThrow();
      expect(interrupted).toBe(true);
      expect(eviction().result).toMatchObject({ outcome: "superseded" });
      expect(f.repo.getJobStatus(jobId)).toBe("failed");
      expect(await fs.readFile(file.canonical)).toEqual(file.bytes);
      await expect(fs.lstat(view)).rejects.toMatchObject({ code: "ENOENT" });
      delete f.adapters.afterCheckpoint;
      const repo = new BooksRepo(f.db);
      repo.retryJob(jobId);
      if (scenario === "retry with replaced bytes") {
        const foreign = Buffer.alloc(file.sizeBytes, 97);
        await fs.rename(file.canonical, file.canonical + ".original");
        await fs.writeFile(file.canonical, foreign, { flag: "wx" });
        await expect(tick(repo)).rejects.toThrow();
        expect(repo.getJobStatus(jobId)).not.toBe("succeeded");
        await expect(fs.lstat(view)).rejects.toMatchObject({ code: "ENOENT" });
        expect(await fs.readFile(file.canonical)).toEqual(foreign);
        expect(await fs.readFile(file.seed)).toEqual(file.bytes);
        return;
      }
      await tick(repo);
    }
    expect(requested).toBe(true);
    expect(f.repo.getJobStatus(jobId)).toBe("succeeded");
    expect(eviction().result).toMatchObject({ outcome: "superseded" });
    expect(f.repo.tv.missingEpisodes(f.request.requestId)).toEqual([]);
    for (const entry of views) expect(await fs.realpath(path.join(f.roots.viewRoot, entry.relativePath))).toBe(entry.contentPath);
    for (const entry of f.files) {
      expect(await fs.readFile(entry.canonical)).toEqual(entry.bytes);
      expect(await fs.readFile(entry.seed)).toEqual(entry.bytes);
    }
  }, integrationTimeoutMs);

test.each(["staged file", "owner marker", "lease"])(
  "superseded TV eviction preserves staging when the %s changes at file-restored-linked", async race => {
    await using f = await fixture();
    const queued = await f.queue();
    const jobId = queued.jobId!;
    f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [jobId]);
    const runId = f.repo.getJobExecution(jobId)!.run_id;
    const plan = f.repo.tvRetention.eviction(queued.evictionId!)!.plan;
    const file = f.files.find(entry => entry.id === plan.files[0]!.id)!;
    const staging = path.join(f.roots.contentRoot, ".podible-tv-retention");
    const marker = path.join(staging, ".owner.json");
    const staged = path.join(staging, plan.id + "-" + file.id + ".mkv");
    const moved = path.join(staging, randomUUID());
    const foreign = Buffer.alloc(file.sizeBytes, 97);
    const owner = JSON.stringify({ contentId: randomUUID() });
    let injected = false;
    f.adapters.afterCheckpoint = async name => {
      if (name === "file-staged") f.repo.tvRetention.restoreDemand(f.scope.targetId, f.request.episodeIds);
      if (name !== "file-restored-linked" || injected) return;
      const original = await fs.lstat(file.canonical);
      expect(original.nlink).toBe(2);
      expect((await fs.lstat(staged)).ino).toBe(original.ino);
      if (race === "staged file") {
        // Keep both links to the original inode while a foreign file takes its old name.
        await fs.rename(staged, moved);
        await fs.writeFile(staged, foreign, { flag: "wx" });
      } else if (race === "owner marker") {
        await fs.rename(marker, moved);
        await fs.writeFile(marker, owner, { flag: "wx" });
      } else {
        expect(f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [runId]).changes).toBe(1);
      }
      injected = true;
    };
    const tick = operationDispatcher({ repo: f.repo, getSettings: () => f.settings, tvRetentionAdapters: f.adapters });
    const error = await tick().catch(error => error);
    expect(injected).toBe(true);
    expect(await fs.readFile(staged)).toEqual(race === "staged file" ? foreign : file.bytes);
    const original = await fs.lstat(file.canonical);
    expect(original.nlink).toBe(2);
    expect((await fs.lstat(race === "staged file" ? moved : staged)).ino).toBe(original.ino);
    if (race === "owner marker") expect(await fs.readFile(marker, "utf8")).toBe(owner);
    for (const entry of f.files) {
      expect(await fs.readFile(entry.canonical)).toEqual(entry.bytes);
      expect(await fs.readFile(entry.seed)).toEqual(entry.bytes);
    }
    expect(error).toBeInstanceOf(Error);
    expect(f.repo.getJobStatus(jobId)).not.toBe("succeeded");
    expect(f.repo.tvRetention.eviction(plan.id)!.finishedAt).toBeNull();
  }, integrationTimeoutMs);

test("withdrawing one of two claims restores the other viewer's season without renewing grace", async () => {
  await using f = await fixture();
  const user = f.repo.identity.upsertUser({ provider: "local", providerUserId: "second", username: "second", isAdmin: false });
  const other = f.repo.tv.request(user.id, catalog, defaultVideoQualityPolicy, catalog.episodes.slice(0, 3).map(ep => ep.key));
  f.db.query("UPDATE lifecycle_requests SET created_at=? WHERE id='tv:' || ?").run(f.repo.tv.requestById(f.request.requestId)!.created_at, other.requestId);
  const queued = await f.queue();
  withdrawTvRequest(f.repo, f.request.requestId);
  await f.start();
  await f.wait(queued.jobId!, "succeeded");
  expect(f.repo.tv.activeRequestCount(f.scope.targetId)).toBe(1);
  expect(f.repo.tv.feedInventory(false).get(f.scope.targetId)!.demand[0]!.episodeIds).toEqual(other.episodeIds);
  expect((await f.service().audit(f.scope)).eligible).toBe(true);
}, integrationTimeoutMs);

for (const checkpoint of ["before-start", "file-staged", "file-unlinked"] as const) {
  test(`withdrawal at ${checkpoint} closes pending eviction without inventing a request`, async () => {
    await using f = await fixture();
    const queued = await f.queue();
    const withdraw = () => withdrawTvRequest(f.repo, f.request.requestId);
    if (checkpoint === "before-start") withdraw();
    else f.adapters.afterCheckpoint = name => { if (name === checkpoint) withdraw(); };
    await f.start();
    await f.wait(queued.jobId!, "succeeded");
    const eviction = f.repo.tvRetention.eviction(queued.evictionId!)!;
    expect(eviction.result).toMatchObject({ outcome: "superseded" });
    expect(f.repo.retention.unfinishedOn(eviction.plan.device)).toBe(false);
    expect(f.repo.tv.activeRequestCount(f.scope.targetId)).toBe(0);
    expect(f.repo.retention.events(tvSeasonKey(f.scope)).map(event => event.action)).toEqual(["evicted", "observed"]);
    const surviving = checkpoint === "file-unlinked" ? 2 : 3;
    expect(f.repo.tvRetention.selected(f.scope.targetId, eviction.plan.episodes)).toHaveLength(surviving);
    expect(tvViewEntries(f.repo.tv, f.roots)).toHaveLength(surviving);
    for (const file of f.files) expect(await fs.readFile(file.seed)).toEqual(file.bytes);
    for (const view of tvViewEntries(f.repo.tv, f.roots))
      expect(await fs.realpath(path.join(f.roots.viewRoot, view.relativePath))).toBe(view.contentPath);
  }, integrationTimeoutMs);
}

test("fresh playback beginning after staging blocks unlink and leaves owned staged bytes for safe retry", async () => {
  await using f = await fixture(); f.adapters.afterCheckpoint = (name) => { if (name === "file-staged") f.playback.active = true; };
  await f.start(); const queued = await f.queue(); f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(queued.jobId!);
  await f.wait(queued.jobId!, "failed"); expect(f.repo.tvRetention.eviction(queued.evictionId!)!.finishedAt).toBeNull();
  const staged = await fs.readdir(path.join(f.roots.contentRoot, ".podible-tv-retention"));
  expect(staged.some((name) => name.endsWith(".mkv"))).toBe(true);
  for (const file of f.files) expect(await fs.readFile(file.seed)).toEqual(file.bytes);
}, integrationTimeoutMs);

test("changed staging ownership after rename blocks unlink rather than adopting a foreign directory", async () => {
  await using f = await fixture();
  f.adapters.afterCheckpoint = async (name) => { if (name === "file-staged") await fs.writeFile(path.join(f.roots.contentRoot, ".podible-tv-retention", ".owner.json"), JSON.stringify({ contentId: randomUUID() })); };
  await f.start(); const queued = await f.queue(); f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(queued.jobId!);
  await f.wait(queued.jobId!, "failed"); expect(f.repo.tvRetention.eviction(queued.evictionId!)!.finishedAt).toBeNull();
  expect((await fs.readdir(path.join(f.roots.contentRoot, ".podible-tv-retention"))).filter((name) => name.endsWith(".mkv"))).toHaveLength(1);
  for (const file of f.files) expect(await fs.readFile(file.seed)).toEqual(file.bytes);
}, integrationTimeoutMs);

test("TV retention router is administrator-only, strict and bounded; preview methods remain read-only", async () => {
  await using f = await fixture(); const router = createTvRetentionRouter(f.adapters);
  const ctx: RpcContext = { repo: f.repo, startTime: 0, request: new Request("http://podible.invalid/rpc"), session: null };
  for (const method of Object.values(router.routes)) await expect(executeMethod<any, any>(method, ctx, {})).rejects.toMatchObject({ code: -32001 });
  ctx.session = { user_id: f.user.id, is_admin: 0 } as RpcContext["session"];
  await expect(executeMethod(router.routes.audit, ctx, f.scope)).rejects.toMatchObject({ code: -32003 });
  ctx.session = { user_id: f.user.id, is_admin: 1 } as RpcContext["session"];
  expect(router.routes.audit.readOnly).toBe(true); expect(router.routes.preview.readOnly).toBe(true); expect(router.routes.evict.readOnly).toBe(false);
  for (const extra of [{ force: true }, { watched: true }, { filePath: "/foreign" }, { seedSeconds: 9_999_999 }])
    await expect(executeMethod(router.routes.audit, ctx, { ...f.scope, ...extra })).rejects.toMatchObject({ code: -32602 });
  await expect(executeMethod(router.routes.preview, ctx, { seasons: Array.from({ length: 4 }, (_, i) => ({ ...f.scope, seasonNumber: i })) })).rejects.toMatchObject({ code: -32602 });
});

for (const checkpoint of ["file-staged", "file-unlinked"]) {
  test(`application season cleanup resumes after ${checkpoint} without touching seed copies`, async () => {
    await using f = await fixture();
    const files = f.files;
    const queued = await f.queue();
    const id = queued.jobId!;
    f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(id);
    const tick = (repo: BooksRepo) => operationDispatcher({ repo, getSettings: () => repo.getSettings(),
      tvRetentionAdapters: f.adapters })();
    f.adapters.afterCheckpoint = async name => { if (name === checkpoint) throw new Error("interrupted"); };
    await expect(tick(f.repo)).rejects.toThrow("interrupted");
    expect(f.repo.getJob(id)?.status).toBe("failed");
    const repo = new BooksRepo(f.db);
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
