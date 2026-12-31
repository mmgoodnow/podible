import { traceFixture } from "./engine-history";
import { reconcileFixtureView, finishVideo, storeVideo, registerVideo, sealVideoSource } from "./video-state";
import { claimOperation, operationRow } from "./operation-row";
import { forBookViewEntries, forMovieAdmission, forStateWrite } from "./inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "./movie-publication";
import { LostLease } from "../../src/runtime/lease";
import { isServiceKind, servicePolicy } from "../../src/service-operations";
import { expect } from "bun:test";
import { LifecycleStore } from "@podible/lifecycle/store";
import { adoptBookContent, bookViewEntries, reconcileBookView } from "../../src/library/book-storage";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { promises as fs } from "node:fs";
import { randomUUID } from "node:crypto";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores, type TestStores } from "./stores";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import type { WorkerHost } from "./native-worker";
import { type RetentionAdapters } from "../../src/media/retention-policy";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";

export const clientId = "transmission:11111111-1111-4111-8111-111111111111";
const facts = { identityVerified: true, cut: "theatrical", source: "web" as const, width: 1920, height: 1080,
  videoCodec: "h264", dynamicRange: "sdr" as const, audioLanguages: ["en"], proper: false };

// These fixtures start with an already verified library. Complete the
// admitted operation under its own lease, together with the owner record.
export function finishFixtureVideo(repo: TestStores, media: "movie" | "tv", id: number, status: "done" | "cancelled" = "done") {
  const run = "acquisition:" + media + ":" + id;
  const claim = claimOperation(repo.operations, acquisitionWork.kind, { ...acquisitionWork, id: run });
  if (!claim) throw Error("Missing newly admitted operation " + run);
  repo.operations.advance(claim, () => {
    finishVideo((media === "movie" ? repo.movies : repo.tv), id);
    return { to: status };
  });
  expect(repo.operations.get(run)).toMatchObject({ kind: "acquisition", status, lease: null });
}

export async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "retention-execution-")));
  const databasePath = path.join(root, "app.sqlite");
  let db = openDatabase(databasePath);
  let repo = testStores(traceFixture(db));
  const settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = path.join(root, "movies");
  settings.movies.plexViewPath = "/fixture/movies";
  settings.movies.plexUrl = "https://plex.invalid";
  settings.movies.plexToken = "private-plex-secret";
  settings.movies.plexSectionId = "4";
  repo.settings.updateSettings(settings);
  const contentRoot = path.join(settings.movies.managedRoot, "objects");
  await prepareVideoStorage(forStateWrite(repo), contentRoot);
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
  const context: WorkerHost = { get db() { return repo.db; }, getSettings: () => repo.settings.ensureSettings(), onLog() {} };
  const add = async (number: number, playCount = 1, viewedDaysAgo = 180, parts = 1) => {
    const movie = { tmdbId: number, title: `Owned movie ${number}`, originalTitle: `Owned movie ${number}`, year: 2020,
      overview: "Fixture", originalLanguage: "en", posterUrl: null, imdbId: null };
    const requested = repo.movies.request(user.id, movie, defaultVideoQualityPolicy);
    const acquisition = queueMovieAcquisition(forMovieAdmission(repo), requested.targetId, "initial").acquisition;
    const files = [];
    for (let index = 0; index < parts; index++) {
      const fileId = randomUUID(), relativePath = `files/${fileId.slice(0, 2)}/${fileId}.mkv`, canonical = path.join(contentRoot, relativePath);
      await fs.mkdir(path.dirname(canonical), { recursive: true });
      await fs.writeFile(canonical, Buffer.alloc(5000, number + index));
      files.push({ fileId, relativePath, canonical });
    }
    const { fileId, relativePath, canonical } = files[0]!;
    const versionId = storeVideo(repo.movies, acquisition.id, facts,
      files.map((file) => ({ id: file.fileId, relativePath: file.relativePath, sizeBytes: 5000, probe: {} })));
    publishFixtureMovie(repo.movies, requested.targetId, versionId, 0);
    finishFixtureVideo(repo, "movie", acquisition.id);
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
    const downloadId = registerVideo(repo.movies, acquisition.id, { clientId, nativeId: hash }, { rootId: "movies", relativePath: hash }, `offer-${number}`);
    sealVideoSource(repo.db, "movie:" + versionId, downloadId);
    torrents.set(hash, { hashString: hash, downloadDir: seedRoot, labels: ["Podible Movies"], files: seedFiles,
      leftUntilDone: 0, secondsSeeding: 0, error: 0, status: 6 });
    watches.set(number, { state: "watched", coverage: "global-all-users", playCount,
      lastViewedAt: new Date(Date.now() - viewedDaysAgo * 86_400_000).toISOString(), activePlayback: "none" });
    await reconcileFixtureView(repo.movies, roots);
    return { requested, acquisition, fileId, relativePath, canonical, versionId, key, seed: path.join(seedRoot, "movie.mkv"), hash, movie, files };
  };
  return { root, roots, contentRoot, settings, user, context, adapters, add, watches, torrents, rpcCalls,
    get repo() { return repo; }, get db() { return db; }, get watchCalls() { return watchCalls; },
    setAvailable(value: number) { available = value; },
    async reopen() { db.close(); db = openDatabase(databasePath); repo = testStores(traceFixture(db)); },
    async [Symbol.asyncDispose]() { db.close(); await fs.rm(root, { recursive: true, force: true }); },
  };
}

export async function addEdition(f:Awaited<ReturnType<typeof fixture>>, volume=f.root) {
  const {repo,settings} = f;
  const root = settings.libraryRoot = path.join(volume,"books");
  await fs.mkdir(root);
  repo.settings.updateSettings(settings);
  const book = repo.catalog.createBook({title:"A volume",author:"An author",addedByUserId:f.user.id});
  const edition = repo.assets.addManifestation({bookId:book.id,kind:"ebook"});
  const source = path.join(root,".podible","downloads","import.epub");
  await fs.mkdir(path.dirname(source),{ recursive:true });
  await fs.writeFile(source,Buffer.alloc(5000,1));
  const file = await adoptBookContent(root,source);
  await fs.unlink(source);
  repo.assets.addAsset({bookId:book.id,kind:"single",mime:"application/epub+zip",totalSize:5000,
    manifestationId:edition.id,files:[{path:file,size:5000,start:0,end:4999,durationMs:0,title:null}]});
  await reconcileBookView(forBookViewEntries(repo),root);
  const link = path.join(root,bookViewEntries(forBookViewEntries(repo),root)[0]!.relativePath);
  const item = "ebook:"+book.id, version = "book:"+edition.id;
  new LifecycleStore(f.db).accessed(item,version);
  f.adapters.now = ()=>Date.now()+91*86400000;
  return {book,item,version,file,link};
}

// Domain-level retirement fault injection only. Job tests use the real dispatcher.
export function claimMaintenance(repo: TestStores, jobId: number, signal?: AbortSignal) {
  const job = repo.jobs.getJob(jobId)!;
  const id = operationRow(repo.db, jobId)!.id;
  if (!isServiceKind(job.type) || servicePolicy[job.type].mode !== "maintenance") throw new Error("Not a maintenance job");
  const claim = claimOperation(repo.operations, job.type, { id, leaseMs: 60000, concurrency: 1 });
  if (!claim || claim.stage !== servicePolicy[job.type].stage) throw new Error("Maintenance claim unavailable");
  return (owner = repo) => {
    const activeLocks = new Set(["*"]);
    const active = (expected: number) => {
      if (expected !== jobId || !activeLocks.has("*")) throw Error("Missing global maintenance ownership");
      signal?.throwIfAborted();
      const row = owner.operations.get(id);
      if (!row || row.lease !== claim.lease || row.due_ms <= Date.now() || operationRow(owner.db, jobId)?.id !== id)
        throw new LostLease();
    };
    active(jobId);
    return { activeLocks, active, key: id };
  };
}
