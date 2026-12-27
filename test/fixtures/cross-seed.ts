import { historicalSeed } from "./historical-reuse";
import { forMovieAdmission, forQueueCrossSeed, forStateWrite } from "./inputs";
import { finishFixtureVideo } from "./pressure";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "./movie-publication";
import { test, expect } from "bun:test";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import bencode from "bencode";
import { createHash, randomUUID } from "node:crypto";
import { openDatabase } from "../../src/db";
import { testStores } from "./stores";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { fixtureMovie, fixtureFacts } from "../fixtures/movie-services";
import { testWorker, type WorkerHost } from "../fixtures/native-worker";
import { crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { type CrossSeedAdapters } from "../../src/media/cross-seed";
import { inspectMetainfo } from "../../src/media/metainfo";
import { TorrentNotFoundError, type TorrentClient, type DownloadLocation } from "../../src/media/torrent-client";
import { materializeReuseLayout } from "../../src/media/reuse-layout";

export async function fixture(original = "abcdefgh", desired = "abcdefgh", sidecar = "", cancelAcquisition = false, descriptor?: Uint8Array) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "podible-cross-seed-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(db), settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = root; repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reuse", username: "reuse", isAdmin: true });
  const request = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
  const acquisition = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
  await prepareVideoStorage(forStateWrite(repo), path.join(root, "objects"));
  const fileId = randomUUID(), relativePath = `files/${fileId.slice(0, 2)}/${fileId}.mkv`;
  const canonical = path.join(root, "objects", relativePath);
  await fs.mkdir(path.dirname(canonical), { recursive: true }); await fs.writeFile(canonical, original, { mode: 0o444 });
  const version = repo.movies.recordVersion(acquisition.id, fixtureFacts(), [{ id: fileId, relativePath, sizeBytes: original.length, probe: {} }]);
  publishFixtureMovie(repo.movies, request.targetId, version, repo.movies.target(request.targetId)!.revision);
  finishFixtureVideo(repo, "movie", acquisition.id, cancelAcquisition ? "cancelled" : "done");
  const files = [{ path: "Pack/renamed.mkv", bytes: Buffer.from(desired) }, ...(sidecar ? [{ path: "Pack/tracker.nfo", bytes: Buffer.from(sidecar) }] : [])];
  const data = Buffer.concat(files.map(file => file.bytes)), pieces: Buffer[] = [];
  for (let i = 0; i < data.length; i += 4) pieces.push(createHash("sha1").update(data.subarray(i, i + 4)).digest());
  const metainfo = descriptor ?? new Uint8Array(bencode.encode({ info: { name: "Pack", "piece length": 4, pieces: Buffer.concat(pieces),
    files: files.map(file => ({ path: [path.basename(file.path)], length: file.bytes.length })) } }));
  const metadata = inspectMetainfo(metainfo);
  const feed = repo.releaseInbox.ensureFeed("reuse-fixture", "Other tracker", "movie", new Date().toISOString());
  const [releaseId] = repo.releaseInbox.ingest(feed.id, [{ mediaType: "movie", title: "A Fixture Film other tracker", provider: "Other tracker",
    url: "https://fixture.invalid/metainfo", guid: "candidate", infoHash: metadata.infoHash, sizeBytes: data.length, seeders: 1, leechers: 0, raw: {} }], new Date().toISOString());
  const scope = { media: "movie" as const, targetId: request.targetId };
  let location: DownloadLocation, checking = 0, running = false, downloaded = false, bytesDone = 0, adds = 0, resumes = 0, stops = 0, seedOnly = false, removed = false;
  const client: TorrentClient = {
    id: `transmission:${randomUUID()}`, capabilities: { pausedAdd: true, recheck: true, derivedLayouts: true, metainfoVersions: [1], readOnlySeeding: true, optimisticSeeding: true },
    async ensureAdded(input) { adds++; location = input.location; seedOnly = Boolean(input.seedOnly); bytesDone = data.length; downloaded = true; return { clientId: this.id, nativeId: metadata.infoHash }; },
    async inspect(ref) { if (removed) throw new TorrentNotFoundError(); return { ref, location, state: checking-- > 0 ? "checking" : !running ? "inactive" : downloaded ? "seeding" : "downloading",
      complete: bytesDone === data.length, sizeBytes: data.length, bytesDone, message: null, observedAt: new Date().toISOString(), downloadBytesPerSecond: 0,
      ...(seedOnly ? { seedOnly: true } : {}) }; },
    async files() { return files.map((file, index) => ({ index, path: path.join(root, "downloads", location.relativePath, file.path) })); },
    async recheck() { throw new Error("Optimistic reuse must not request a bulk hash scan"); },
    async resume() { expect(seedOnly).toBe(true); resumes++; running = true; },
    async resumeSeedOnly(ref) { if (!seedOnly) throw new Error("Not seed-only"); return this.resume(ref); },
    async quiesce() { stops++; running = false; }, async removeRecord(ref) { expect(ref.nativeId).toBe(metadata.infoHash); running = false; removed = true; },
  };
  // Explicit test adapter supplies independent writable storage on Linux too.
  // Native clone correctness/unsupported behavior is covered by reuse-layout tests.
  const materialize = materializeReuseLayout;
  const adapters: CrossSeedAdapters = { client: () => client, fetchMetainfo: async () => metainfo, materialize, pollMs: 1, maxPolls: 20 };
  const ctx: WorkerHost = { db: repo.db, getSettings: () => repo.settings.ensureSettings(), crossSeedAdapters: adapters };
  const command = crossSeedCommandSchema.parse({ operationId: randomUUID(), scope, releaseId,
    policy: { minimumReuseRatio: 0.4, maximumExtraBytes: 8 } });
  return { root, db, repo, ctx, command, canonical, metadata, version, adapters, metainfo,
    counts: () => ({ adds, resumes, stops }), cleanup: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

export async function execute(f: Awaited<ReturnType<typeof fixture>>, receipt = historicalSeed(forQueueCrossSeed(f.repo), f.command), allowFailure = false) {
  if (allowFailure) f.db.query("UPDATE operations SET max_attempts=1 WHERE receipt=?").run(receipt.jobId);
  const runtime = await testWorker(f.ctx);
  try {
    await runtime.reconcile();
    const end = Date.now() + 10_000;
    while (!["succeeded", "failed"].includes(f.repo.jobs.getJob(receipt.jobId)?.status ?? "")) {
      if (Date.now() > end) throw new Error("Reuse runtime timed out"); await Bun.sleep(10);
    }
    if (!allowFailure) {
      expect(f.repo.jobs.getJob(receipt.jobId)?.error).toBeNull();
      expect(f.repo.jobs.getJob(receipt.jobId)?.status).toBe("succeeded");
    }
    const completed=f.repo.crossSeed.receipt(f.command.operationId)!;
    if (!completed.jobId) throw Error("Missing historical job");
    return {...completed,jobId:completed.jobId};
  } finally { await runtime.stop(); }
}
