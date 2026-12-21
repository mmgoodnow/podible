import { forRequestTvSelection, forTvAdmission } from "../fixtures/inputs";
import { rpcContext, type RpcOptions } from "../fixtures/rpc";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { expect, spyOn, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { appRouter } from "../../src/trpc";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { tvRouter } from "../../src/rpc/tv-router";
import { catalogRouter } from "../../src/rpc/catalog-router";
import type { RpcMethodDefinition } from "../../src/rpc/framework";
import type { AdminTransmissionReader } from "../../src/runtime/admin-torrents";
import { RpcError } from "../../src/rpc/shared";
import { configuredTvCatalog, TmdbTvCatalog, TvCatalogError, type TvCatalog } from "../../src/tv/catalog";
import { nativeTvRequestScope, requestTvSelection } from "../../src/tv/service";
import * as native from "../../src/tv/native";
import type { TvSyncServices } from "../../src/tv/sync";
import type { TvCatalogEntry } from "../../src/tv/types";
import { dispatchSync } from "../fixtures/sync-worker";
import { runWorker } from "../../src/worker";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { seedTvCrossSeed } from "../fixtures/tv-cross-seed";
import { readTvCrossSeedLayoutCoverage } from "../../src/media/cross-seed-monitor";
import { captureReuseRoot, prepareReuseLayoutRoot } from "../../src/media/reuse-layout";
import { reuseDigest } from "@podible/application/reuse-digest";

async function setup() {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "native-tv-"));
  const file = path.join(root, "app.sqlite");
  const db = openDatabase(file);
  const repo = testStores(db); repo.settings.ensureSettings();
  for (const username of ["one", "two", "admin"]) {
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: username, username, isAdmin: username === "admin" });
    repo.identity.createSession(user.id, hashSessionToken(username), null, "browser");
  }
  const fixture = fixtureTvCatalog();
  const router = tvRouter;
  const ctx = (token = "one", providers: RpcOptions["providers"] = { tv: fixture }) => rpcContext(repo, token, { providers });
  async function call<K extends keyof typeof router.routes>(method: K, input: Record<string, unknown> = {}, token = "one") {
    return ctx(token).execute(router.routes[method] as RpcMethodDefinition, input);
  }
  function count(table: string) { return (db.query(`SELECT COUNT(*) AS n FROM ${table}`).get() as { n: number }).n; }
  const outbox = () => db.query("SELECT * FROM job_executions").all();
  const refreshJobs = new Set<number>();
  const otherExecutions = () => db.query<{ job_id: number }, []>("SELECT job_id FROM job_executions")
    .all().filter(row => !refreshJobs.has(row.job_id));
  async function refresh(owner = repo) {
    const job = owner.jobs.createJob({ type: "tv_sync", maxAttempts: 1 });
    using resolved = spyOn(configuredTvCatalog(owner.settings.ensureSettings()), "resolve").mockImplementation(id => fixture.catalog.resolve(id));
    const original = native.refreshNativeTvRequests;
    let result: ReturnType<typeof original> | undefined;
    using observed = spyOn(native, "refreshNativeTvRequests").mockImplementation((...args) => result = original(...args));
    await dispatchSync(db, { db: owner.db, getSettings: () => owner.settings.ensureSettings(), onLog() {} }, job.id);
    refreshJobs.add(job.id);
    expect(observed).toHaveBeenCalledTimes(1);
    if (!result) throw new Error("Missing native refresh result");
    return await result;
  }
  async function close() { db.close(); await fs.rm(root, { recursive: true, force: true }); }
  return { root, file, db, repo, fixture, router, ctx, call, count, outbox, otherExecutions, refresh, close };
}

test("USER TV catalog/request methods authenticate before provider access and leave administrative audit methods unchanged", async () => {
  const s = await setup();
  try {
    for (const [method, input] of [["search", { query: "show" }], ["details", { tmdbId: 70 }],
      ["request", { tmdbId: 70, seasonNumbers: [1] }], ["myRequests", {}], ["myRequest", { requestId: 1 }], ["withdraw", { requestId: 1 }], ["retryMyRequest", { requestId: 1 }]] as const) {
      await expect(s.call(method, input, "invalid")).rejects.toMatchObject({ code: -32001 });
      expect(s.router.routes[method].auth).toBe("user");
    }
    expect(s.fixture.calls).toEqual({ search: 0, details: 0, resolve: 0 });
    expect(s.count("lifecycle_requests")).toBe(0);
    for (const method of ["status", "list", "get", "sync", "backfill", "retry"] as const) {
      expect(tvRouter.routes[method].auth).toBe("admin");
      await expect(s.call(method, {}, "one")).rejects.toMatchObject({ code: -32003 });
    }
    expect(await s.call("search", { query: "work" })).toMatchObject({ configured: true, unavailableReason: null, results: [{ tmdbId: 70 }] });
    expect(await s.call("details", { tmdbId: 70 })).toMatchObject({ series: { numberingScheme: "tvdb:aired", seasons: [
      { seasonNumber: 0, requestable: false }, { seasonNumber: 1, requestable: true }, { seasonNumber: 2, requestable: true },
    ] }, specials: [{ episodeKey: "tvdb:7000", episodeNumber: 1, title: "Special", available: false, requested: false }] });
  } finally { await s.close(); }
});

test("own-request progress groups exact season coverage, omits private evidence, and retries cannot touch another user's request", async () => {
  const s = await setup();
  try {
    const entry = s.fixture.entry(); entry.episodes.at(-1)!.airDate = "2020-01-01"; s.fixture.setEntry(entry);
    const requested = (await s.call("request", { tmdbId: 70, seasonNumbers: [1,2] }) as any).request;
    expect(requested.progress.seasons.map((season: any) => season.seasonNumber)).toEqual([1,2]);
    expect(requested.progress.seasons[0]).toMatchObject({ total: 3, available: 0, future: 2, stage: "queued" });
    expect(requested.progress.activeBatches).toBe(2);
    const count = s.count("lifecycle_acquisitions");
    await expect(s.call("retryMyRequest", { requestId: requested.requestId }, "two")).rejects.toMatchObject({ code: -32003 });
    await s.call("retryMyRequest", { requestId: requested.requestId });
    expect(s.count("lifecycle_acquisitions")).toBe(count);
    await s.call("withdraw", { requestId: requested.requestId });
    await expect(s.call("retryMyRequest", { requestId: requested.requestId })).rejects.toThrow("withdrawn");
    expect(JSON.stringify(requested.progress)).not.toContain("decision_json");
  } finally { await s.close(); }
});

test("request detail distinguishes stale speed from last reported bytes and excludes earlier attempts", async () => {
  const s = await setup();
  try {
    const entry = s.fixture.entry(); entry.episodes.at(-1)!.airDate = "2020-01-01"; s.fixture.setEntry(entry);
    const { request } = await s.call("request", { tmdbId: 70, seasonNumbers: [1,2] }) as any;
    const batches = s.repo.tv.acquisitions(request.targetId);
    expect(batches).toHaveLength(2);
    const clientId = `transmission:${randomUUID()}`;
    const attach = (hash: string, observedAt: string, bytesDone: number) => {
      const ref = { clientId, nativeId: hash.repeat(40) };
      const location = { rootId: "tv", relativePath: "private-slot" };
      const id = s.repo.tv.bindDownload(batches[0]!.id, ref, location, "private-offer");
      s.repo.tv.bindDownload(batches[1]!.id, ref, location, "private-offer");
      s.repo.tv.observeDownload(id, { ref, location, observedAt, bytesDone, sizeBytes: 1000,
        downloadBytesPerSecond: 50, state: "downloading", complete: false, message: "private tracker diagnostic" });
      return id;
    };
    for (const b of batches) s.repo.tv.event(request.targetId, b.id, `download-${b.id}`, "downloading", "Downloading");
    attach("a", new Date().toISOString(), 250);
    attach("b", new Date(Date.now() - 61_000).toISOString(), 999);
    const rejected = attach("c", new Date().toISOString(), 500);
    for (const b of batches) s.repo.tv.recordEpisodeRejection(b.id, "old-attempt", rejected, "private-offer", []);
    const detail = (await s.call("myRequest", { requestId: request.requestId }) as any).request;
    const expected = { bytesDone: 250, sizeBytes: 1000, bytesPerSecond: 50, etaSeconds: 15 };
    expect(detail.progress.download).toEqual(expected);
    expect(detail.progress.seasons.map((season: any) => season.download)).toEqual([expected, expected]);
    expect(detail.progress.seasons[0].episodes.map(({ number, status }: any) => [number, status]))
      .toEqual([[1, "downloading"], [2, "upcoming"], [3, "upcoming"]]);
    expect(detail.availableEpisodes).toBe(0);
    expect(JSON.stringify(detail)).not.toContain("private tracker diagnostic");
    expect(JSON.stringify(detail)).not.toContain("private-slot");
    expect(JSON.stringify(detail)).not.toContain("private-offer");
    const list = await s.call("myRequests") as any;
    expect(list.requests[0].progress).toMatchObject({ download: null, seasons: [{ episodes: [] }, { episodes: [] }] });
    const lastReportedAt = new Date(Date.now() - 90_000).toISOString();
    for (const b of batches) s.db.query("UPDATE tv_events SET created_at=? WHERE acquisition_id=? AND stage='downloading'")
      .run(new Date(Date.now() - 120_000).toISOString(), b.id);
    attach("a", lastReportedAt, 300);
    const updated = (await s.call("myRequest", { requestId: request.requestId }) as any).request;
    expect(updated.progress.download).toEqual({ bytesDone: 1299, sizeBytes: 2000, bytesPerSecond: null, etaSeconds: null, lastReportedAt });

    const settings = s.repo.settings.ensureSettings();
    settings.tv.managedRoot = await fs.realpath(s.root);
    s.repo.settings.updateSettings(settings);
    const downloadDir = path.join(settings.tv.managedRoot, "downloads", "private-slot");
    await fs.mkdir(downloadDir, { recursive: true });
    let reads = 0, leftUntilDone = 600, secondLeft = 0, secondRate = 0, offline = false;
    const transmission: AdminTransmissionReader = { clientId, rpc: { async call(method, args) {
      reads++;
      expect(method).toBe("torrent-get");
      expect(args?.ids).toEqual(["a".repeat(40), "b".repeat(40)]);
      if (offline) throw new Error("Transmission unavailable");
      return { torrents: [
        { hashString: "a".repeat(40), downloadDir, labels: ["Podible TV"], status: 4,
          leftUntilDone, sizeWhenDone: 1000, rateDownload: 80, error: 0, errorString: "" },
        { hashString: "b".repeat(40), downloadDir, labels: ["Podible TV"], status: secondLeft ? 4 : 6,
          leftUntilDone: secondLeft, sizeWhenDone: 1000, rateDownload: secondRate, error: 0, errorString: "" },
      ] };
    } } };
    const show = () => s.ctx("one", { catalog: transmission }).execute(catalogRouter.routes.tvEntry, { entryId: request.entryId });
    expect((await show()).progress.download).toEqual({ bytesDone: 400, sizeBytes: 1000, bytesPerSecond: 80, etaSeconds: 8 });
    expect(reads).toBe(1);
    leftUntilDone = 500;
    expect((await show()).progress.download?.bytesDone).toBe(500);
    secondLeft = 100;
    expect((await show()).progress.download?.etaSeconds).toBeNull();
    secondRate = 2;
    expect((await show()).progress.download?.etaSeconds).toBe(50);
    offline = true;
    expect((await show()).progress.download).toEqual(updated.progress.download);
    expect((await s.call("myRequest", { requestId: request.requestId }) as any).request.progress.download)
      .toEqual(updated.progress.download);
  } finally { await s.close(); }
});

test("a publishing batch only marks the episodes actually in its version", async () => {
  const s = await setup();
  try {
    const entry = s.fixture.entry();
    entry.episodes[2]!.airDate = "2020-01-01";
    s.fixture.setEntry(entry);
    const { request } = await s.call("request", { tmdbId: 70, seasonNumbers: [1] }) as any;
    const batch = s.repo.tv.acquisitions(request.targetId)[0]!;
    const episodes = s.repo.tv.entry(request.entryId)!.episodes;
    const first = episodes.find(ep => ep.key === "tvdb:7001")!;
    s.repo.tv.recordVersion(batch.id, { identityVerified: true }, [{
      id: randomUUID(), relativePath: "files/episode.mkv", sizeBytes: 5, probe: {}, episodeIds: [first.id],
    }]);
    s.repo.tv.event(request.targetId, batch.id, "publish-partial", "publishing", "Publishing selected file");
    const show = await s.ctx().execute(catalogRouter.routes.tvEntry, { entryId: request.entryId });
    expect(show.progress.seasons.find(season => season.seasonNumber === 1)?.episodes.map(ep => ep.status))
      .toEqual(["publishing", "missing", "upcoming"]);
    expect(show.availableEpisodes).toBe(0);
  } finally { await s.close(); }
});

test("episode explanations use only exact batch scope and an episode retry stays within existing demand", async () => {
  const s = await setup();
  try {
    const entry = s.fixture.entry();
    entry.episodes[3]!.airDate = "2020-01-01";
    s.fixture.setEntry(entry);
    const { request } = await s.call("request", { tmdbId: 70, seasonNumbers: [1] }) as any;
    const [first, future, other] = s.repo.tv.entry(request.entryId)!.episodes.filter(ep =>
      ep.numbering.some(n => n.season === 1));
    const batch = s.repo.tv.acquisitions(request.targetId)[0]!;
    s.repo.tv.decision(batch.id, { batchEpisodeIds: [first!.id], blockedCode: "no-match" });
    s.repo.tv.event(request.targetId, batch.id, "blocked-example", "blocked", "private upstream diagnostics");
    s.repo.tv.finishAcquisition(batch.id);

    const show = await s.ctx().execute(catalogRouter.routes.tvEntry, { entryId: request.entryId });
    const episodes = show.progress.seasons.find(season => season.seasonNumber === 1)!.episodes;
    expect(episodes[0]).toMatchObject({ id: first!.id, lastAttempt: { outcome: "no-match" }, retryRequestId: request.requestId });
    expect(episodes[1]).toMatchObject({ id: future!.id, lastAttempt: null, retryRequestId: null });
    expect(episodes[2]).toMatchObject({ id: other!.id, lastAttempt: null, retryRequestId: request.requestId });
    expect(JSON.stringify(show)).not.toContain("private upstream diagnostics");
    await expect(s.call("retryMyRequest", { requestId: request.requestId, episodeId: first!.id }, "two")).rejects.toMatchObject({ code: -32003 });
    await expect(s.call("retryMyRequest", { requestId: request.requestId, episodeId: future!.id })).rejects.toThrow("missing, aired");
    await s.call("retryMyRequest", { requestId: request.requestId, episodeId: first!.id });
    await s.call("retryMyRequest", { requestId: request.requestId, episodeId: first!.id });
    const acquisitions = s.repo.tv.acquisitions(request.targetId);
    expect(acquisitions).toHaveLength(2);
    expect(JSON.parse(acquisitions[0]!.decision_json!).batchEpisodeIds).toEqual([first!.id]);
  } finally { await s.close(); }
});

test("one show exposes exact Plex coverage and safe cross-seeds, not another viewer's request actions", async () => {
  const s = await setup();
  try {
    const { request } = await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any;
    const episodes = s.repo.tv.entry(request.entryId)!.episodes;
    const show = () => s.ctx("two").execute(catalogRouter.routes.tvEntry, { entryId: request.entryId });
    await expect(show()).rejects.toMatchObject({ code: -32602 });
    const details = async () => (await s.call("details", { tmdbId: 70 }, "two")) as any;
    expect((await details()).seasons.find((season: any) => season.number === 2)).toEqual({ number: 2, available: 0, requested: false });
    const a = queueTvAcquisition(forTvAdmission(s.repo), request.requestId, "initial").acquisition;
    const published = episodes.filter(ep => ["tvdb:7004", "tvdb:7001"].includes(ep.key));
    const files = published.map(ep => ({
      id: randomUUID(), relativePath: `files/${ep.id}.mkv`, sizeBytes: 10, probe: {}, episodeIds: [ep.id],
    }));
    const version = s.repo.tv.recordVersion(a.id, { identityVerified: true }, files);
    s.repo.tv.stagePublication(request.targetId, version, 0);
    s.repo.tv.promotePublication(request.targetId, version, 0, {verified:published.map(ep=>"tv:"+request.targetId+":"+ep.id)});
    s.repo.tv.clearPublication(request.targetId, version);
    s.repo.tv.finishAcquisition(a.id);
    expect((await details()).showId).toBe(request.entryId);
    expect((await details()).seasons.filter((season: any) => season.number > 0)).toEqual([
      { number: 1, available: 1, requested: false }, { number: 2, available: 1, requested: false },
    ]);
    const before = s.count("lifecycle_requests");
    await expect(s.call("request", { tmdbId: 70, seasonNumbers: [2] }, "two")).rejects.toThrow("already in Plex");
    expect(s.count("lifecycle_requests")).toBe(before);

    const { infoHash } = seedTvCrossSeed(s.repo, request.targetId, "Fixture S02", files.map(f => f.id));
    const managed = await fs.realpath(s.root);
    const planId = "a".repeat(64), generation = `reuse/.podible-reuse-${planId}-${randomUUID()}`;
    const downloads = path.join(managed, "downloads");
    const reuseRoot = path.join(downloads, "reuse"), clientId = "transmission:fixture";
    await fs.mkdir(downloads);
    await prepareReuseLayoutRoot({ rootPath: reuseRoot, ownerId: clientId });
    const root = await captureReuseRoot({ rootPath: reuseRoot, markerName: ".podible-reuse-root.json", ownerId: clientId });
    const data = path.join(downloads, generation, "data");
    await fs.mkdir(data, { recursive: true });
    const canonical = path.join(managed, "objects", files[1]!.relativePath);
    await fs.mkdir(path.dirname(canonical), { recursive: true });
    await fs.writeFile(canonical, "video bytes");
    await fs.symlink(canonical, path.join(data, "episode.mkv"));
    await fs.symlink(managed, path.join(data, "not-content.mkv"));
    const capabilities = { cow: "unavailable", symlinkMode: "verified-read-only" };
    const stat = await fs.lstat(path.dirname(data), { bigint: true });
    await fs.writeFile(path.join(path.dirname(data), ".podible-reuse-layout.json"), JSON.stringify({
      version: 1, planId, definitionDigest: reuseDigest({ id: planId, root, capabilities }), capabilities,
      generation: { device: String(stat.dev), inode: String(stat.ino) },
      files: ["episode.mkv", "not-content.mkv"].map(path => ({ path, kind: "symlink" })),
    }));
    seedTvCrossSeed(s.repo, request.targetId, "Legacy Fixture S02", [], generation + "/data");
    const removed = seedTvCrossSeed(s.repo, request.targetId, "Removed Fixture S02", [files[0]!.id]);
    s.db.run("DELETE FROM lifecycle_seed_files WHERE transfer_id=?", ["torrent:" + removed.torrentId]);
    s.db.query("DELETE FROM lifecycle_transfers WHERE registration_id=?").run(removed.torrentId);
    expect((await show()).crossSeeds.find(seed => seed.title === "Legacy Fixture S02")?.episodeIds).toEqual([]);
    const [candidate, ...rest] = s.repo.crossSeed.tvLayoutCoverageCandidates("", 10);
    expect(rest).toEqual([]);
    const paths = await readTvCrossSeedLayoutCoverage(managed, clientId, candidate!.locationJson, () => {});
    expect(paths).toEqual([files[1]!.relativePath]);
    await expect(readTvCrossSeedLayoutCoverage(managed, "foreign-client", candidate!.locationJson, () => {})).rejects.toThrow("ownership");
    s.repo.crossSeed.recordTvLayoutCoverage(candidate!, paths);
    expect(s.repo.crossSeed.tvLayoutCoverageCandidates("", 10)).toEqual([]);
    const visible = await show();
    expect(visible.availableEpisodes).toBe(2);
    expect(visible.requests).toEqual([]);
    expect(visible.progress.seasons.find(season => season.seasonNumber === 1)?.episodes[0]).toMatchObject({ status: "ready" });
    expect(visible.crossSeeds.sort((a, b) => a.title.localeCompare(b.title))).toEqual([
      { title: "Fixture S02", provider: "Fixture Indexer", status: "registered", reusedBytes: 42, episodeIds: published.map(ep => ep.id) },
      { title: "Legacy Fixture S02", provider: "Fixture Indexer", status: "registered", reusedBytes: 42, episodeIds: [published[1]!.id] },
    ]);
    for (const secret of [infoHash, "private-path", "private-token", "private.invalid", "private diagnostic", ...files.map(f => f.id)])
      expect(JSON.stringify(visible)).not.toContain(secret);
    const { request: partial } = await s.call("request", { tmdbId: 70, seasonNumbers: [1] }, "two") as any;
    const cards = await s.call("requestCards", {}, "two") as any;
    expect(cards.requests).toMatchObject([{ requestId: partial.requestId, entryId: request.entryId, requestedEpisodes: 3, availableEpisodes: 1 }]);
    expect(cards.requests[0].entry).not.toHaveProperty("episodes");
  } finally { await s.close(); }
});

test("regular episodes require season selection and unsupported mappings roll back all intent", async () => {
  const s = await setup();
  try {
    for (const input of [{ tmdbId: 70, seasonNumbers: [] }, { tmdbId: 70, seasonNumbers: [1, 1] }, { tmdbId: 70, seasonNumbers: [0] },
      { tmdbId: 70, seasonNumbers: [-1] }, { tmdbId: 70, seasonNumbers: [1.5] }, { tmdbId: 70, seasonNumbers: ["1"] },
      { tmdbId: 70, seasonNumbers: [1], episodeIds: [7001] }, { tmdbId: 70, seasonNumbers: [1], episodeKeys: ["tvdb:7001"] },
      { tmdbId: 70, seasonNumbers: [1], episodeLimit: 1 }, { tmdbId: 70, seasonNumbers: [1], url: "https://wrong.invalid" }])
      await expect(s.call("request", input)).rejects.toMatchObject({ code: -32602 });
    expect(s.fixture.calls.resolve).toBe(0);
    await expect(s.call("request", { tmdbId: 70, seasonNumbers: [1, 99] })).rejects.toMatchObject({ code: -32602 });
    for (const mutate of [
      (entry: ReturnType<typeof s.fixture.entry>) => { entry.episodes[1]!.key = "ephemeral:tvdb:700:1:1"; },
      (entry: ReturnType<typeof s.fixture.entry>) => { entry.tmdbId = 71; },
      (entry: ReturnType<typeof s.fixture.entry>) => { entry.episodes[1]!.numbering = []; },
    ]) {
      const entry = s.fixture.entry(); mutate(entry); s.fixture.setEntry(entry);
      await expect(s.call("request", { tmdbId: 70, seasonNumbers: [1] })).rejects.toMatchObject({ code: -32602 });
    }
    for (const table of ["tv_entries", "lifecycle_requests", "lifecycle_request_items", "tv_target_keys", "lifecycle_acquisitions", "retention_resources"])
      expect(s.count(table)).toBe(0);
    expect(s.outbox()).toEqual([]);
  } finally { await s.close(); }
});

test("native requests select all known season episodes including future/undated, exclude other seasons, and deduplicate concurrent submissions", async () => {
  const s = await setup();
  try {
    const posterUrl = "https://image.tmdb.org/t/p/w342/native.jpg";
    s.fixture.setEntry({ ...s.fixture.entry(), posterUrl });
    const [first, second] = await Promise.all([s.call("request", { tmdbId: 70, seasonNumbers: [1] }), s.call("request", { tmdbId: 70, seasonNumbers: [1] })]) as any[];
    const request = first.request;
    expect(request.entry.posterUrl).toBe(posterUrl);
    expect(await s.call("myRequests")).toMatchObject({ requests: [{ entry: { posterUrl } }] });
    expect(second.request.requestId).toBe(request.requestId);
    expect(request.seasonNumbers).toEqual([1]); expect(request.requestedEpisodes).toBe(3); expect(request.futureEpisodes).toBe(2);
    expect(s.repo.tv.requestedEpisodes(request.requestId).map((ep) => ep.key)).toEqual(["tvdb:7001", "tvdb:7002", "tvdb:7003"]);
    expect(s.count("lifecycle_requests")).toBe(1); expect(s.count("lifecycle_acquisitions")).toBe(1); expect(s.outbox()).toHaveLength(1);
    expect(s.repo.tv.origins()).toEqual([]);
    expect(s.repo.retention.get({ namespace: "tv-target", id: String(request.targetId) })?.desiredPresence).toBe("present");
    const other = await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any;
    expect(other.request.requestId).not.toBe(request.requestId);
    expect(other.request.targetId).toBe(request.targetId); expect(other.request.requestedEpisodes).toBe(1);
    expect(other.request.acquisitions).toEqual([]); expect(s.outbox()).toHaveLength(1);
    const ordered = await s.call("request", { tmdbId: 70, seasonNumbers: [2, 1] }) as any;
    const reordered = await s.call("request", { tmdbId: 70, seasonNumbers: [1, 2] }) as any;
    expect(ordered.request.requestId).toBe(reordered.request.requestId);
    expect(ordered.request.seasonNumbers).toEqual([1, 2]);
    expect(s.repo.tv.requestedEpisodes(ordered.request.requestId).map((ep) => ep.key)).toEqual(["tvdb:7001", "tvdb:7002", "tvdb:7003", "tvdb:7004"]);
    expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { await s.close(); }
});

function addSpecial(entry: TvCatalogEntry, id: number, number: number, airDate = "2020-01-01") {
  entry.episodes.push({ ...structuredClone(entry.episodes[0]!), key: `tvdb:${id}`, title: `Special ${number}`, airDate,
    refs: [{ provider: "tvdb", id: String(id), source: "verified-catalog" }],
    numbering: [{ scheme: "tvdb:aired", season: 0, episode: number, absolute: null, source: "verified-catalog" }] });
}

test("special selection verifies provider identity and queues only selected aired specials with regular season intent", async () => {
  const s = await setup();
  try {
    const entry = s.fixture.entry();
    addSpecial(entry, 7010, 2); addSpecial(entry, 7011, 3, "2099-01-01"); addSpecial(entry, 7012, 4);
    entry.episodes.at(-1)!.refs = [];
    s.fixture.setEntry(entry);
    const details = async () => (await s.call("details", { tmdbId: 70 }, "two") as any).specials;
    expect((await details()).map((special: any) => special.episodeKey)).toEqual(["tvdb:7000", "tvdb:7010", "tvdb:7011"]);
    for (const specialEpisodeKeys of [["tvdb:7001"], ["tvdb:7012"], ["tvdb:99999"], ["s00e01"],
      ["tvdb:9007199254740992"], ["tvdb:7000", "tvdb:7000"]])
      await expect(s.call("request", { tmdbId: 70, seasonNumbers: [1], specialEpisodeKeys })).rejects.toMatchObject({ code: -32602 });
    expect(s.count("lifecycle_requests")).toBe(0); expect(s.outbox()).toEqual([]);
    const selection = { tmdbId: 70, seasonNumbers: [2], specialEpisodeKeys: ["tvdb:7000", "tvdb:7011"] };
    const [first, second] = await Promise.all([s.call("request", selection),
      s.call("request", { ...selection, specialEpisodeKeys: [...selection.specialEpisodeKeys].reverse() })]) as any[];
    const request = first.request;
    expect(second.request.requestId).toBe(request.requestId);
    expect(request).toMatchObject({ seasonNumbers: [0, 2], specialEpisodeKeys: selection.specialEpisodeKeys, requestedEpisodes: 3, futureEpisodes: 2 });
    const members = s.repo.tv.requestedEpisodes(request.requestId);
    expect(members.map(ep => ep.key)).toEqual(["tvdb:7000", "tvdb:7004", "tvdb:7011"]);
    const batches = s.repo.tv.acquisitions(request.targetId);
    expect(batches.map(batch => JSON.parse(batch.decision_json!).batchEpisodeIds)).toEqual([[members[0]!.id]]);
    expect(await details()).toMatchObject([{ requested: true }, { requested: false }, { requested: true }]);
    for (const user of ["one", "two"]) {
      await expect(s.call("request", { tmdbId: 70, specialEpisodeKeys: ["tvdb:7010", "tvdb:7000"] }, user)).rejects.toThrow("already requested");
    }
    expect(s.count("lifecycle_requests")).toBe(1); expect(s.outbox()).toHaveLength(1);
    const version = s.repo.tv.recordVersion(batches[0]!.id, { identityVerified: true }, [{
      id: randomUUID(), relativePath: "files/special.mkv", sizeBytes: 5, probe: {}, episodeIds: [members[0]!.id],
    }]);
    s.repo.tv.stagePublication(request.targetId, version, 0);
    s.repo.tv.promotePublication(request.targetId, version, 0, {verified:["tv:"+request.targetId+":"+members[0]!.id]});
    expect((await details())[0]).toMatchObject({ available: true });
    await expect(s.call("request", { tmdbId: 70, specialEpisodeKeys: ["tvdb:7000"] }, "two")).rejects.toThrow("already in Plex");
    const single = await s.call("request", { tmdbId: 70, specialEpisodeKeys: ["tvdb:7010"] }, "two") as any;
    expect(single.request).toMatchObject({ seasonNumbers: [0], requestedEpisodes: 1, specialEpisodeKeys: ["tvdb:7010"] });
    const local = await s.ctx("two").execute(catalogRouter.routes.tvEntry, { entryId: request.entryId });
    expect(local.requests).toMatchObject([{ id: single.request.requestId, seasons: [0] }]);
  } finally { await s.close(); }
});

test("refresh follows a selected special by stable key without adding new specials or replacing a lost identity", async () => {
  const s = await setup();
  try {
    const { request } = await s.call("request", { tmdbId: 70, specialEpisodeKeys: ["tvdb:7000"] }) as any;
    const before = s.repo.tv.requestedEpisodeIds(request.requestId);
    const entry = s.fixture.entry();
    entry.episodes[0]!.numbering[0]!.episode = 7;
    addSpecial(entry, 7010, 1); s.fixture.setEntry(entry);
    expect(nativeTvRequestScope(s.repo.tv.requestById(request.requestId)!)).toEqual({ tmdbId: 70, seasonNumbers: [], specialEpisodeKeys: ["tvdb:7000"] });
    expect(await s.refresh()).toEqual({ refreshed: 1, errors: [] });
    expect(s.repo.tv.requestedEpisodeIds(request.requestId)).toEqual(before);
    expect(s.repo.tv.requestedEpisodes(request.requestId)[0]!.numbering[0]!.episode).toBe(7);
    entry.episodes.shift(); s.fixture.setEntry(entry);
    expect((await s.refresh()).errors[0]?.message).toContain("not a verified TVDB special");
    expect(s.repo.tv.requestedEpisodeIds(request.requestId)).toEqual(before);
    expect(s.otherExecutions()).toHaveLength(1);
  } finally { await s.close(); }
});

test("legacy season-zero requests remain readable and cover their existing special episodes", async () => {
  const s = await setup();
  try {
    const legacy = s.repo.tv.requestSeasons(s.repo.identity.getSessionByTokenHash(hashSessionToken("one"))!.user_id, s.fixture.entry(), s.repo.settings.ensureSettings().movies.qualityPolicy, [0]);
    expect(await s.call("myRequest", { requestId: legacy.requestId })).toMatchObject({ request: { seasonNumbers: [0], specialEpisodeKeys: [] } });
    await expect(s.call("request", { tmdbId: 70, specialEpisodeKeys: ["tvdb:7000"] }, "two")).rejects.toThrow("already requested");
    await s.call("withdraw", { requestId: legacy.requestId });
    expect(await s.call("request", { tmdbId: 70, specialEpisodeKeys: ["tvdb:7000"] }, "two")).toMatchObject({ request: { requestedEpisodes: 1 } });
  } finally { await s.close(); }
});

test("native outbox failure atomically rolls back catalog identity, requests, retention and jobs", async () => {
  const s = await setup();
  try {
    s.db.exec(`CREATE TRIGGER fail_native_tv_outbox BEFORE INSERT ON job_executions
      WHEN (SELECT type FROM jobs WHERE id=NEW.job_id)='tv_acquire'
      BEGIN SELECT RAISE(ABORT,'injected native TV outbox failure'); END`);
    await expect(s.call("request", { tmdbId: 70, seasonNumbers: [1] })).rejects.toThrow("outbox failure");
    for (const table of ["tv_entries", "tv_episodes", "tv_entry_episodes", "lifecycle_requests", "lifecycle_request_items", "tv_target_keys", "lifecycle_acquisitions", "retention_resources", "jobs", "job_executions"])
      expect(s.count(table)).toBe(0);
    s.db.exec("DROP TRIGGER fail_native_tv_outbox");
    await s.call("request", { tmdbId: 70, seasonNumbers: [1] });
    expect(s.outbox()).toHaveLength(1);
  } finally { await s.close(); }
});

test("own request RPC hides other users' scope and diagnostics; withdrawal preserves shared demand and durable cancellation", async () => {
  const s = await setup();
  try {
    const first = (await s.call("request", { tmdbId: 70, seasonNumbers: [1] }) as any).request;
    const second = (await s.call("request", { tmdbId: 70, specialEpisodeKeys: ["tvdb:7000"] }, "two") as any).request;
    expect(first.targetId).toBe(second.targetId);
    const acquisition = s.repo.tv.acquisitions(first.targetId).find((a) => a.request_id === first.requestId)!;
    s.repo.tv.decision(acquisition.id, { url: "https://private.invalid/?token=secret", otherRequest: second.requestId });
    s.repo.tv.event(first.targetId, acquisition.id, "private-native-event", "blocked", "Private diagnostic token=secret");
    const handler = createPodibleFetchHandler(s.repo.db, Date.now(), null);
    async function rpc(method: string, params = {}, token = "one") {
      return (await (await handler(new Request("http://localhost/rpc", { method: "POST", headers: {
        cookie: `podible_session=${token}`, "Content-Type": "application/json",
      }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: `tv.${method}`, params }) }))).json()) as any;
    }
    expect((await rpc("myRequests", {}, "invalid")).error.code).toBe(-32001);
    const listed = (await rpc("myRequests")).result.requests;
    expect(listed).toHaveLength(1); expect(listed[0].requestId).toBe(first.requestId);
    expect(listed[0].acquisitions).toHaveLength(1); expect(listed[0].acquisitions[0].decision).toBeNull();
    expect(JSON.stringify(listed)).not.toContain("secret"); expect(JSON.stringify(listed)).not.toContain("private.invalid");
    expect((await rpc("myRequest", { requestId: second.requestId })).error.code).toBe(-32003);
    expect((await rpc("withdraw", { requestId: second.requestId })).error.code).toBe(-32003);
    expect((await rpc("withdraw", { requestId: second.requestId }, "admin")).error.code).toBe(-32003);
    expect((await rpc("myRequest", { requestId: 99999 })).error.code).toBe(-32003);
    s.db.query("UPDATE lifecycle_requests SET created_at='2020-01-01T00:00:00.000Z' WHERE id='tv:' || ?").run(first.requestId);
    expect((await rpc("withdraw", { requestId: first.requestId })).result.request.withdrawn).toBe(true);
    expect(s.repo.jobs.getJobStatus(first.acquisitions[0].jobId) === "cancelled").toBe(true);
    expect(s.db.query("SELECT * FROM job_executions JOIN operations ON operations.id=run_id WHERE status='cancelled' AND job_id=?").all(first.acquisitions[0].jobId)).toHaveLength(1);
    expect(s.repo.jobs.getJob(second.acquisitions[0].jobId)!.status).toBe("queued");
    expect(s.repo.tv.activeRequestCount(first.targetId)).toBe(1);
    expect(s.count("tv_episodes")).toBe(5);
    expect(s.repo.retention.get({ namespace: "tv-target", id: String(first.targetId) })?.desiredPresence).toBe("present");
    const commands = s.count("job_executions");
    await rpc("withdraw", { requestId: first.requestId }); expect(s.count("job_executions")).toBe(commands);
    const before = Date.now();
    const restored = (await s.call("request", { tmdbId: 70, seasonNumbers: [1] }) as any).request;
    expect(Date.parse(s.repo.tv.requestById(first.requestId)!.created_at)).toBeGreaterThanOrEqual(before);
    expect(restored.requestId).toBe(first.requestId); expect(restored.withdrawn).toBe(false);
    expect(restored.acquisitions[0].jobId).not.toBe(first.acquisitions[0].jobId);
  } finally { await s.close(); }
});

test("native future-only season intent survives reopening, metadata expansion, and air-date changes without premature acquisition", async () => {
  const s = await setup();
  try {
    const first = (await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any).request;
    const before = s.repo.tv.requestedEpisodeIds(first.requestId);
    expect(s.outbox()).toEqual([]);
    const entry = s.fixture.entry();
    entry.episodes.push({ key: "tvdb:7005", title: "Announced later", airDate: null, runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 2, episode: 2, absolute: null, source: "verified-catalog" }] });
    entry.episodes[4]!.airDate = "2020-01-01";
    s.fixture.setEntry(entry);
    const reopenedDb = openDatabase(s.file), reopened = testStores(reopenedDb);
    try {
      expect(nativeTvRequestScope(reopened.tv.requestById(first.requestId)!)).toEqual({ tmdbId: 70, seasonNumbers: [2] });
      expect(await s.refresh(reopened)).toEqual({ refreshed: 1, errors: [] });
      expect(reopened.tv.requestedEpisodes(first.requestId).map((ep) => ep.key)).toEqual(["tvdb:7004", "tvdb:7005"]);
      expect(reopened.tv.requestedEpisodeIds(first.requestId)[0]).toBe(before[0]);
      expect(reopened.tv.requestedEpisodes(first.requestId)[0]!.airDate).toBe("2020-01-01");
      expect(s.otherExecutions()).toEqual([]); // Feed arrival, not metadata refresh, initiates acquisition.
      expect((await s.refresh(reopened)).refreshed).toBe(1);
      expect(reopened.tv.requests()).toHaveLength(1);
    } finally { reopenedDb.close(); }
  } finally { await s.close(); }
});

test("metadata refresh preserves withdrawal and eviction fences and rejects lost or conflicting work/episode identities", async () => {
  const s = await setup();
  try {
    const first = (await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any).request;
    const key = { namespace: "tv-target", id: String(first.targetId) };
    s.repo.retention.evict(key, { expectedRevision: s.repo.retention.get(key)!.revision, reason: "Explicit eviction" });
    const evicted = s.repo.retention.get(key)!;
    expect((await s.refresh()).refreshed).toBe(1);
    expect(s.repo.retention.get(key)).toEqual(evicted); expect(s.otherExecutions()).toEqual([]);
    const entry = s.fixture.entry(); entry.key = "anilist:999"; s.fixture.setEntry(entry);
    expect((await s.refresh()).errors[0]!.message).toContain("work or episode");
    expect(s.repo.tv.entries()).toHaveLength(1);
    entry.key = "tvdb:700"; entry.episodes[4]!.key = "tvdb:99999"; s.fixture.setEntry(entry);
    expect((await s.refresh()).errors).toHaveLength(1);
    expect(s.repo.tv.requestedEpisodes(first.requestId)[0]!.key).toBe("tvdb:7004");
    await s.call("withdraw", { requestId: first.requestId });
    const calls = s.fixture.calls.resolve;
    expect(await s.refresh()).toEqual({ refreshed: 0, errors: [] });
    expect(s.fixture.calls.resolve).toBe(calls);
    expect(s.repo.tv.requestById(first.requestId)!.withdrawn_at).not.toBeNull();
  } finally { await s.close(); }
});

test("typed tRPC convention consumes exactly the same USER schemas/handlers and never infers anime work structure", async () => {
  const s = await setup();
  try {
    const client = appRouter.createCaller(s.ctx());
    const entry = s.fixture.entry(); entry.key = "anilist:800"; entry.anime = false; s.fixture.setEntry(entry);
    const requested = await client.tv.request({ tmdbId: 70, seasonNumbers: [2] });
    expect(requested.request.entry.key).toBe("anilist:800");
    expect((await client.tv.myRequest({ requestId: requested.request.requestId })).request.seasonNumbers).toEqual([2]);
    expect((await client.tv.details({ tmdbId: 70 })).series!.seasons).toHaveLength(3);
    const special = await client.tv.request({ tmdbId: 70, specialEpisodeKeys: ["tvdb:7000"] });
    expect(special.request.specialEpisodeKeys).toEqual(["tvdb:7000"]);
    await expect(appRouter.createCaller(s.ctx("two")).tv.myRequest({ requestId: requested.request.requestId })).rejects.toThrow("TV request not found");
    await expect(appRouter.createCaller(s.ctx("invalid")).tv.request({ tmdbId: 70, seasonNumbers: [1] })).rejects.toThrow("Unauthorized");
    expect(s.repo.tv.origins()).toEqual([]);
  } finally { await s.close(); }
});

test("unconfigured and temporarily unavailable catalogs are not disguised as successful empty discoveries", async () => {
  const s = await setup();
  try {
    expect(await s.ctx("one", {}).execute(tvRouter.routes.search, { query: "show" })).toMatchObject({ configured: false, unavailableReason: expect.stringContaining("movies.tmdbAccessToken"), results: [] });
    const unavailable = () => s.ctx("one", { tv: { catalog: { ...s.fixture.catalog,
      async search() { throw new TvCatalogError("TMDB unavailable; retry later"); },
      async details() { throw new TvCatalogError("TMDB unavailable; retry later"); },
      async resolve() { throw new TvCatalogError("Canonical mapping unavailable; check Sonarr", "unsupported"); },
    } } });
    expect(await unavailable().execute(tvRouter.routes.search, { query: "show" })).toMatchObject({ configured: true, unavailableReason: "TMDB unavailable; retry later", results: [] });
    expect(await unavailable().execute(tvRouter.routes.details, { tmdbId: 70 })).toMatchObject({ configured: true, unavailableReason: "TMDB unavailable; retry later", series: null });
    await expect(unavailable().execute(tvRouter.routes.request, { tmdbId: 70, seasonNumbers: [1] })).rejects.toBeInstanceOf(RpcError);
    expect(s.count("lifecycle_requests")).toBe(0);
  } finally { await s.close(); }
});

test("native season scope is complete beyond fifty episodes and catalog reads occur before the request transaction", async () => {
  const s = await setup();
  try {
    const entry = s.fixture.entry();
    entry.episodes = Array.from({ length: 64 }, (_, index) => ({ key: `tvdb:${9000 + index}`, title: "Episode", runtimeMinutes: 24,
      airDate: index < 60 ? "2020-01-01" : null,
      numbering: [{ scheme: "tvdb:aired", season: 1, episode: index + 1, absolute: null, source: "verified-catalog" }],
    }));
    s.fixture.setEntry(entry);
    const result = await requestTvSelection(forRequestTvSelection(s.repo), { ...s.fixture.catalog, async resolve(tmdbId) {
      expect(s.db.inTransaction).toBe(false); return s.fixture.catalog.resolve(tmdbId);
    } }, s.repo.identity.getSessionByTokenHash(hashSessionToken("one"))!.user_id, { tmdbId: 70, seasonNumbers: [1] });
    expect(s.repo.tv.requestedEpisodes(result.requestId)).toHaveLength(64);
    expect(s.outbox()).toHaveLength(1);
  } finally { await s.close(); }
});

test("a new show not added to Sonarr is requestable via actual SkyHook provider IDs/numbering without any Sonarr or Seerr mutation", async () => {
  const s = await setup();
  try {
    const calls: { url: URL; init?: RequestInit }[] = [];
    const catalog = new TmdbTvCatalog("shared-token", { url: "", apiKey: "" }, { fetcher: async (input, init) => {
      const url = new URL(String(input)); calls.push({ url, init });
      if (url.hostname === "api.themoviedb.org") return Response.json({ id: 70, name: "A Work", original_name: "A Work",
        first_air_date: "2020-01-01", external_ids: { tvdb_id: 700 }, seasons: [{ season_number: 1, name: "TMDB season", episode_count: 2 }] });
      if (url.href === "https://skyhook.sonarr.tv/v1/tvdb/shows/en/700") return Response.json({
        tvdbId: 700, tmdbId: 70, title: "A Work", episodes: [
          { tvdbShowId: 700, tvdbId: 7001, title: "Aired", seasonNumber: 2, episodeNumber: 1, airDate: "2020-01-01" },
          { tvdbShowId: 700, tvdbId: 7002, title: "Future", seasonNumber: 2, episodeNumber: 2, airDate: "2099-01-01" },
        ],
      });
      throw new Error("Unexpected provider call");
    } });
    const caller = () => s.ctx("one", { tv: { catalog } });
    const details = await caller().execute(tvRouter.routes.details, { tmdbId: 70 });
    expect(details.series!.seasons).toMatchObject([{ seasonNumber: 2, requestable: true }]);
    const requested = await caller().execute(tvRouter.routes.request, { tmdbId: 70, seasonNumbers: [2] });
    expect(requested.request.requestedEpisodes).toBe(2); expect(requested.request.futureEpisodes).toBe(1);
    expect(s.repo.tv.requestedEpisodes(requested.request.requestId).map((ep) => ep.key)).toEqual(["tvdb:7001", "tvdb:7002"]);
    expect(s.repo.tv.requestedEpisodes(requested.request.requestId)[0]!.numbering[0]!.source).toBe("skyhook:v1:tvdb:aired:700");
    expect(s.outbox()).toHaveLength(1); expect(s.repo.tv.origins()).toEqual([]);
    expect(calls).toHaveLength(2); expect(calls.every((call) => call.init?.method === "GET")).toBe(true);
    expect([...new Headers(calls[1]!.init?.headers)]).toEqual([]);
  } finally { await s.close(); }
});

test("normal tv_sync refreshes native season intent without Seerr and checkpoints metadata intake without acquisition", async () => {
  const s = await setup();
  try {
    const first = (await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any).request;
    const entry = s.fixture.entry();
    entry.episodes.push({ key: "tvdb:7005", title: "Newly announced", airDate: "2099-02-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 2, episode: 2, absolute: null, source: "verified-catalog" }] });
    s.fixture.setEntry(entry);
    const sync = async (tvSyncServices?: TvSyncServices) => {
      const job = s.repo.jobs.createJob({ type: "tv_sync", maxAttempts: 1 });
      using catalog = spyOn(configuredTvCatalog(s.repo.settings.ensureSettings()), "resolve").mockImplementation(id => s.fixture.catalog.resolve(id));
      await dispatchSync(s.db, { db: s.repo.db, getSettings: () => s.repo.settings.ensureSettings(), tvSyncServices, onLog() {} }, job.id);
    };
    const bridge = new Proxy({} as TvSyncServices, { get() { throw new Error("Seerr bridge must not be touched"); } });
    await sync(bridge);
    expect(s.repo.tv.requestedEpisodes(first.requestId).map((ep) => ep.key)).toEqual(["tvdb:7004", "tvdb:7005"]);
    const resolved = s.fixture.calls.resolve;
    await sync(bridge);
    expect(s.fixture.calls.resolve).toBeGreaterThan(resolved); expect(s.repo.tv.requests()).toHaveLength(1);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
    expect(s.repo.tv.origins()).toEqual([]);
    expect(s.db.query("SELECT * FROM app_state WHERE key LIKE 'tv-seerr-feed:%'").all()).toEqual([]);
    const settings = s.repo.settings.ensureSettings();
    settings.movies.seerr.url = "https://seerr.invalid"; settings.movies.seerr.apiKey = "movie-bridge-key";
    s.repo.settings.updateSettings(settings);
    // A movie-only Seerr configuration must not activate an unconfigured TV bridge.
    await sync();
    expect(s.db.query("SELECT * FROM app_state WHERE key LIKE 'tv-seerr-feed:%'").all()).toEqual([]);
  } finally { await s.close(); }
});

test("native metadata intake logs unavailable mapping and fences configuration changes before persisting episode membership", async () => {
  const s = await setup();
  try {
    const first = (await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any).request;
    const logs: string[] = [];
    const ctx = { db: s.repo.db, getSettings: () => s.repo.settings.ensureSettings(), onLog: (line: string) => { logs.push(line); } };
    const sync = async (resolve: TvCatalog["resolve"]) => {
      const job = s.repo.jobs.createJob({ type: "tv_sync", maxAttempts: 1 });
      using catalog = spyOn(configuredTvCatalog(s.repo.settings.ensureSettings()), "resolve").mockImplementation(resolve);
      await dispatchSync(s.db, ctx, job.id);
    };
    await sync(async () => { throw new TvCatalogError("SkyHook unavailable; retry later"); });
    expect(logs[0]).toContain(`request=${first.requestId} metadata unavailable: SkyHook unavailable`);
    expect(s.repo.tv.requestedEpisodes(first.requestId)).toHaveLength(1);
    await expect(sync(async tmdbId => {
      const settings = s.repo.settings.ensureSettings(); settings.movies.tmdbAccessToken = "rotated"; s.repo.settings.updateSettings(settings);
      return s.fixture.catalog.resolve(tmdbId);
    })).rejects.toThrow("configuration changed");
    expect(s.repo.tv.requestedEpisodes(first.requestId)).toHaveLength(1);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
  } finally { await s.close(); }
});

test("real application tRPC wiring exposes USER TV discovery and own-request reads while preserving admin audit authorization", async () => {
  const s = await setup();
  try {
    const first = (await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any).request;
    const handler = createPodibleFetchHandler(s.repo.db, Date.now(), null);
    const query = (name: string, input: unknown, token = "one") => handler(new Request(
      `http://localhost/api/trpc/tv.${name}?input=${encodeURIComponent(JSON.stringify(input))}`,
      { headers: { cookie: `podible_session=${token}` } },
    ));
    expect((await query("search", { query: "show" }, "invalid")).status).toBe(401);
    const unavailable = await query("search", { query: "show" });
    expect(unavailable.status).toBe(200);
    expect(await unavailable.json()).toMatchObject({ result: { data: { configured: false, unavailableReason: expect.any(String), results: [] } } });
    expect((await query("myRequest", { requestId: first.requestId })).status).toBe(200);
    expect((await query("myRequest", { requestId: first.requestId }, "two")).status).toBe(403);
    expect((await query("list", {})).status).toBe(403);
    expect((await query("list", {}, "admin")).status).toBe(200);
  } finally { await s.close(); }
});

test("normal scheduler refreshes active native seasons without Sonarr or Seerr, not through title searches or acquisition", async () => {
  const s = await setup();
  let stop = false;
  let worker: Promise<void> | undefined;
  try {
    const first = (await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any).request;
    const settings = s.repo.settings.ensureSettings(); settings.movies.tmdbAccessToken = "shared-fixture-token"; s.repo.settings.updateSettings(settings);
    const entry = s.fixture.entry();
    entry.episodes.push({ key: "tvdb:7005", title: "New episode", airDate: "2099-02-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 2, episode: 2, absolute: null, source: "verified-catalog" }] });
    s.fixture.setEntry(entry);
    using catalog = spyOn(configuredTvCatalog(settings), "resolve").mockImplementation(id => s.fixture.catalog.resolve(id));
    worker = runWorker({ db: s.repo.db, getSettings: () => s.repo.settings.ensureSettings(), shouldStop: () => stop, onLog() {} });
    const deadline = Date.now() + 5000;
    while (s.repo.jobs.listJobsByType("tv_sync")[0]?.status !== "succeeded") {
      if (Date.now() > deadline) throw new Error("Native metadata scheduling timed out");
      await Bun.sleep(20);
    }
    await Bun.sleep(220);
    expect(s.repo.jobs.listJobsByType("tv_sync")).toHaveLength(1);
    expect(s.repo.jobs.listJobsByType("tv_shadow_sync")).toEqual([]);
    expect(s.repo.jobs.listJobsByType("movie_dual_write_sync")).toEqual([]);
    expect(s.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
    expect(s.repo.tv.requestedEpisodes(first.requestId).map((ep) => ep.key)).toEqual(["tvdb:7004", "tvdb:7005"]);
    expect(s.fixture.calls.search).toBe(0); expect(s.fixture.calls.resolve).toBe(2);
  } finally { stop = true; await worker; await s.close(); }
});

test.each(["withdrawn", "unconfigured"] as const)("normal scheduler skips %s native season demand and keeps shadow Sonarr-only", async (condition) => {
  const s = await setup();
  let stop = false;
  let worker: Promise<void> | undefined;
  try {
    const first = (await s.call("request", { tmdbId: 70, seasonNumbers: [2] }) as any).request;
    const settings = s.repo.settings.ensureSettings();
    settings.tv.sonarrUrl = "https://sonarr.invalid"; settings.tv.sonarrApiKey = "fixture";
    settings.movies.tmdbAccessToken = condition === "withdrawn" ? "shared-fixture-token" : "";
    s.repo.settings.updateSettings(settings);
    if (condition === "withdrawn") await s.call("withdraw", { requestId: first.requestId });
    let observed = 0;
    worker = runWorker({ db: s.repo.db, getSettings: () => s.repo.settings.ensureSettings(), shouldStop: () => stop, onLog() {},
      tvShadowServices: {
        async observe() { observed++; return []; },
        async inspect() { throw new Error("No cases to evaluate"); },
        async probe() { throw new Error("No files to probe"); },
      },
    });
    const deadline = Date.now() + 5000;
    while (s.repo.jobs.listJobsByType("tv_shadow_sync")[0]?.status !== "succeeded") {
      if (Date.now() > deadline) throw new Error("TV shadow scheduling timed out");
      await Bun.sleep(20);
    }
    await Bun.sleep(120);
    expect(s.repo.jobs.listJobsByType("tv_sync")).toEqual([]);
    expect(s.repo.jobs.listJobsByType("tv_shadow_sync")).toHaveLength(1);
    expect(observed).toBe(1);
    expect(s.fixture.calls.resolve).toBe(1);
  } finally { stop = true; await worker; await s.close(); }
});
