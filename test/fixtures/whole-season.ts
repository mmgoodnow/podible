import { traceFixture } from "./engine-history";
import { reconcileFixtureView, sealVideoSource, registerVideo, storeVideo, stageVideo, publishVideo, clearVideo } from "./video-state";
import { operationRow } from "./operation-row";
import { forStateWrite, forTvRetentionService } from "./inputs";
import { finishFixtureVideo } from "./pressure";
import { expect } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { stagePublication } from "../../src/db/lifecycle/publications";
import { testStores } from "./stores";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { tvRoots, tvViewEntries } from "../../src/tv/publication";
import { TvRetentionService, type TvRetentionAdapters } from "../../src/media/tv-retention";
import { createTvRetentionPlexReader } from "../../src/media/tv-retention-plex";
import { testWorker } from "../fixtures/native-worker";

const clientId = `transmission:${"b".repeat(8)}-${"b".repeat(4)}-${"b".repeat(4)}-${"b".repeat(4)}-${"b".repeat(12)}`;
const torrentHash = "a".repeat(40);
export const catalog = { key: "tvdb:700", tvdbId: 700, tmdbId: 1700, title: "Whole Season", aliases: [], year: 2020, anime: false, relations: [],
  episodes: [1, 2, 3, 4].map((id) => ({ key: `tvdb:${7000 + id}`, title: `Episode ${id}`, airDate: "2020-01-01", runtimeMinutes: 24,
    numbering: [{ scheme: "tvdb:aired", season: id === 4 ? 2 : 1, episode: id === 4 ? 1 : id, absolute: null }],
    refs: [{ provider: "tvdb" as const, id: String(7000 + id), source: "fixture" }] })),
};

export const jobWaitMs = 20_000;
export const integrationTimeoutMs = jobWaitMs + 10_000;

export async function fixture(options: { identicalMembers?: boolean; multi?: boolean; crossSeasonFile?: boolean } = {}, shared?: Pick<Awaited<ReturnType<typeof import("./pressure").fixture>>,"root"|"db"|"repo"|"settings">) {
  const root = shared?.root ?? await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-retention-")));
  const db = shared?.db ?? openDatabase(path.join(root, "app.sqlite"));
  const repo = shared?.repo ?? testStores(traceFixture(db)), settings = shared?.settings ?? repo.settings.ensureSettings();
  settings.tv.managedRoot = path.join(root, "tv"); settings.tv.plexViewPath = "/server/tv"; settings.tv.plexSectionId = "3";
  settings.movies.plexUrl = "http://plex.fixture.invalid"; settings.movies.plexToken = "private-plex-token"; repo.settings.updateSettings(settings);
  const roots = tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath); await prepareVideoStorage(forStateWrite(repo), roots.contentRoot);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "tv-retention", username: "admin", isAdmin: true });
  const request = repo.tv.request(user.id, catalog, defaultVideoQualityPolicy, catalog.episodes.slice(0, options.multi || options.crossSeasonFile ? 4 : 3).map((episode) => episode.key));
  const key = { namespace: "tv-target", id: String(request.targetId) };
  repo.retention.request(key, { expectedRevision: 0, reason: "Explicit complete season request" });
  const { acquisition, shared: reused } = repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial" }).primary!;
  expect(reused).toBe(false);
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
  const registration = registerVideo(repo.tv, acquisition.key!, { clientId, nativeId: torrentHash }, { rootId: "tv", relativePath: "season-pack" }, "verified-season-pack");
  const versionId = storeVideo(repo.tv, acquisition.key!, { identityVerified: true,
    source: { ref: { clientId, nativeId: torrentHash }, offerKey: "verified-season-pack" } },
    files.map(({ id, relativePath, sizeBytes, probe, episodeIds }) => ({ id, relativePath, sizeBytes, probe, episodeIds })));
  sealVideoSource(db, "tv:" + versionId, registration);
  // This one corruption fixture deliberately has no valid Plex destination.
  if (options.crossSeasonFile)
    repo.tv.transaction(() => stagePublication(db, "tv", request.targetId, versionId, 0, undefined, acquisition.key!, 0));
  else stageVideo(repo.tv, request.targetId, versionId, 0);
  publishVideo(repo.tv, request.targetId, versionId, 0, {
    verified:files.flatMap(file=>file.episodeIds.map(id=>"tv:"+request.targetId+":"+id)),
  });
  clearVideo(repo.tv, request.targetId, versionId);
  finishFixtureVideo(repo, "tv", acquisition.key!);
  // Plex cannot render a combined file across seasons. Audit the selected file directly.
  if (!options.crossSeasonFile) await reconcileFixtureView(repo.tv, roots);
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
  const service = () => new TvRetentionService(forTvRetentionService(repo), adapters);
  let runtime: Awaited<ReturnType<typeof testWorker>> | undefined;
  const start = async () => runtime = await testWorker({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), tvRetentionAdapters: adapters,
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
      const job = repo.jobs.getJob(jobId);
      if (job?.status === expected) return;
      if (!job || job.status === "succeeded" || job.status === "failed" || job.status === "cancelled" || performance.now() >= deadline) {
        const runId = operationRow(repo.db, jobId)?.id;
        const run = runId ? repo.operations.get(runId) : undefined;
        throw new Error(`TV retention job ${jobId}: expected ${expected}, got ${job?.status ?? "missing"}; ` +
          `error=${job?.error ?? "none"}; operation=${run?.status ?? "missing"}`);
      }
      await Bun.sleep(10);
    }
  };
  return { root, db, repo, settings, roots, user, request, key, files, views, scope, adapters, engine, playback, rpcCalls, requests, logs, service, queue, start, stop, wait,
    async [Symbol.asyncDispose]() { await stop(); if(shared) return; db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}
