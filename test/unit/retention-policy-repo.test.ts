import { storeVideo, registerVideo, sealVideoSource } from "../fixtures/video-state";
import { finishFixtureVideo } from "../fixtures/pressure";
import { forMovieAdmission, forStateWrite } from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { expect, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { testStores } from "../fixtures/stores";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { retentionEvictionPlanSchema } from "../../src/media/retention-policy-types";

async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "retention-fence-")));
  const filename = path.join(root, "app.sqlite"), db = openDatabase(filename);
  const repo = testStores(db), settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = root; settings.movies.plexViewPath = "/fixture/movies"; repo.settings.updateSettings(settings);
  const contentRoot = path.join(root, "objects"); await prepareVideoStorage(forStateWrite(repo), contentRoot);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "fence", username: "viewer", isAdmin: true });
  const movie = { tmdbId: 1, title: "Owned movie", originalTitle: "Owned movie", year: 2020, overview: "Fixture",
    originalLanguage: "en", posterUrl: null, imdbId: null };
  const request = repo.movies.request(user.id, movie, defaultVideoQualityPolicy);
  const acquisition = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
  const fileId = randomUUID(), relativePath = `files/${fileId.slice(0, 2)}/${fileId}.mkv`, canonical = path.join(contentRoot, relativePath);
  await fs.mkdir(path.dirname(canonical), { recursive: true }); await fs.writeFile(canonical, Buffer.alloc(5000, 65));
  const facts = { identityVerified: true, source: "web" as const, cut: null, proper: false, width: 1280, height: 720,
    videoCodec: "h264", dynamicRange: "sdr" as const, audioLanguages: ["en"] };
  const versionId = storeVideo(repo.movies, acquisition.id, facts, [{ id: fileId, relativePath, sizeBytes: 5000, probe: {} }]);
  publishFixtureMovie(repo.movies, request.targetId, versionId, 0); finishFixtureVideo(repo, "movie", acquisition.id);
  const old = new Date(Date.now() - 90 * 86_400_000).toISOString();
  db.query("UPDATE lifecycle_requests SET created_at=?").run(old); db.query("UPDATE retention_events SET created_at=?").run(old);
  const stat = await fs.stat(canonical, { bigint: true });
  const plan = retentionEvictionPlanSchema.parse({ id: randomUUID(), targetId: request.targetId, mode: "operator", reason: "Fixture eviction",
    expectedRevision: 1, expectedTargetRevision: 1, activeVersionId: versionId, intentRevision: 2, targetRevision: 2,
    settingsHash: createHash("sha256").update(JSON.stringify(repo.settings.readSettings())).digest("hex"),
    contentId: JSON.parse(await fs.readFile(path.join(contentRoot, ".podible-content.json"), "utf8")).id, device: String(stat.dev),
    views: repo.movies.publicationViewRows(request.targetId, false)
      .map(view => ({ relativePath: view.relativePath, contentRelativePath: view.content })),
    files: [{ id: fileId, relativePath, sizeBytes: 5000, device: String(stat.dev), inode: String(stat.ino),
      mtimeNs: String(stat.mtimeNs), ctimeNs: String(stat.ctimeNs), allocatedBytes: Number(stat.blocks * 512n), reclaimableBytes: Number(stat.blocks * 512n) }],
    createdAt: new Date().toISOString() });
  const eviction = repo.retention.queueEviction(plan, (evictionId) => repo.jobs.schedule({ type: "retention_cleanup", payload: { evictionId } }).id);
  function supersede(files:{present:string[]; absent:string[]}) {
    repo.jobs.transaction(() => repo.retention.removals.finish(eviction.id,{outcome:"superseded",...files,
      restore:present => repo.retention.restoreMovie(plan,present)}));
    return repo.retention.eviction(eviction.id)!;
  }
  return { supersede, db, repo, root, filename, user, movie, request, fileId, versionId, canonical, facts, eviction,
    async [Symbol.asyncDispose]() { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

test("replaying cleanup requires the same plan and never queues a second job", async () => {
  await using f = await fixture();
  const {plan} = f.eviction;
  const enqueue = () => { throw new Error("Unexpected second job"); };
  expect(f.repo.retention.queueEviction(plan,enqueue)).toEqual(f.eviction);
  expect(() => f.repo.retention.queueEviction({...plan,targetId:plan.targetId+1},enqueue)).toThrow("operation conflict");
  expect(f.repo.retention.eviction(plan.id)).toEqual(f.eviction);
});

test("immediate eviction fence excludes another SQLite writer through the short synchronous effect", async () => {
  await using f = await fixture(); const other = openDatabase(f.filename);
  other.exec("PRAGMA busy_timeout=0");
  try {
    const result = f.repo.retention.withEvictionFence(f.eviction.id, () => {
      expect(() => other.query("UPDATE lifecycle_requests SET created_at=created_at WHERE id='movie:' || ?").run(f.request.requestId)).toThrow(/locked|busy/i);
      return 42;
    });
    expect(result).toBe(42);
    expect(() => other.query("UPDATE lifecycle_requests SET created_at=created_at WHERE id='movie:' || ?").run(f.request.requestId)).not.toThrow();
  } finally { other.close(); }
});

test("eviction fence rejects async and thenable effects and does not run after a newer request", async () => {
  await using f = await fixture(); let called = false;
  expect(() => f.repo.retention.withEvictionFence(f.eviction.id, async () => { called = true; })).toThrow("synchronous");
  expect(called).toBe(false);
  expect(() => f.repo.retention.withEvictionFence(f.eviction.id, () => ({ then() {} }))).toThrow("thenable");
  f.repo.movies.request(f.user.id, f.movie, defaultVideoQualityPolicy);
  expect(() => f.repo.retention.withEvictionFence(f.eviction.id, () => { called = true; })).toThrow("superseded");
  expect(called).toBe(false);
  expect((await fs.stat(f.canonical)).size).toBe(5000);
});

test("superseded eviction restores a proven complete selection without retiring restored canonical identities", async () => {
  await using f = await fixture();
  f.repo.movies.request(f.user.id, f.movie, defaultVideoQualityPolicy);
  const completed = f.supersede({ present: [f.fileId], absent: [] });
  expect(completed.finishedAt).not.toBeNull(); expect(completed.result).toMatchObject({ outcome: "superseded", selectionRestored: true });
  expect(f.repo.retention.get({ namespace: "movie-target", id: String(f.request.targetId) })).toMatchObject({ desiredPresence: "present", actualPresence: "present" });
  expect(f.repo.movies.target(f.request.targetId)!.active_version_id).toBe(f.versionId);
  expect(f.repo.retention.retiredFileIds(f.request.targetId)).toEqual([]);
  const events = f.repo.retention.events({ namespace: "movie-target", id: String(f.request.targetId) });
  expect(f.supersede({ present: [f.fileId], absent: [] })).toEqual(completed);
  expect(f.repo.retention.events({ namespace: "movie-target", id: String(f.request.targetId) })).toEqual(events);
});

test("supersession retains only verified absence tombstones and never overwrites a newer selected version", async () => {
  await using f = await fixture();
  f.repo.movies.request(f.user.id, f.movie, defaultVideoQualityPolicy);
  const acquisition = queueMovieAcquisition(forMovieAdmission(f.repo), f.request.targetId, "recovery").acquisition;
  const id = randomUUID();
  const newer = storeVideo(f.repo.movies, acquisition.id, f.facts, [{ id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 5000, probe: {} }]);
  publishFixtureMovie(f.repo.movies, f.request.targetId, newer, 2); finishFixtureVideo(f.repo, "movie", acquisition.id);
  await fs.unlink(f.canonical);
  f.supersede({ present: [], absent: [f.fileId] });
  expect(f.repo.movies.target(f.request.targetId)!.active_version_id).toBe(newer);
  expect(f.repo.retention.retiredFileIds(f.request.targetId)).toEqual([f.fileId]);
  expect(f.repo.retention.get({ namespace: "movie-target", id: String(f.request.targetId) })).toMatchObject({ desiredPresence: "present", actualPresence: "unknown" });
});

test("supersession cannot bless absent identities outside the immutable plan", async () => {
  await using f = await fixture(); f.repo.movies.request(f.user.id, f.movie, defaultVideoQualityPolicy);
  expect(() => f.supersede({ present: [], absent: [randomUUID()] })).toThrow("partition");
  expect(f.repo.retention.eviction(f.eviction.id)!.finishedAt).toBeNull();
});

test("seed bindings include every removal-file origin but not other downloads attempted for the same version", async () => {
  await using f = await fixture();
  const first = f.repo.movies.acquisitions(f.request.targetId)[0]!;
  const original = registerVideo(f.repo.movies, first.id, { clientId: "fixture-client", nativeId: "a".repeat(40) }, { rootId: "movies", relativePath: "old-seed" }, "old-release");
  sealVideoSource(f.repo.db, "movie:" + f.versionId, original);
  f.repo.movies.request(f.user.id, f.movie, defaultVideoQualityPolicy);
  const next = queueMovieAcquisition(forMovieAdmission(f.repo), f.request.targetId, "recovery").acquisition;
  const id = randomUUID();
  const version = storeVideo(f.repo.movies, next.id, f.facts, [{ id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 5000, probe: {} }]);
  finishFixtureVideo(f.repo, "movie", next.id);
  const bind = (hash: string) => registerVideo(f.repo.movies, next.id, { clientId: "fixture-client", nativeId: hash.repeat(40) },
    { rootId: "movies", relativePath: `new-seed-${hash}` }, `new-release-${hash}`);
  bind("b");
  const source = bind("c");
  expect(f.repo.retention.seedDownloads(f.request.targetId, [id])).toEqual([]);
  sealVideoSource(f.repo.db, "movie:" + version, source);
  const origins = (ids: string[]) => f.repo.retention.seedDownloads(f.request.targetId, ids).map(row => row.native_id).sort();
  expect(origins([id, id])).toEqual(["c".repeat(40)]);
  expect(origins([f.fileId, id])).toEqual(["a".repeat(40), "c".repeat(40)]);
  expect(f.repo.retention.seedDownloads(999, [id])).toEqual([]);
  expect(f.repo.retention.seedDownloads(f.request.targetId, [f.fileId]).map((row) => row.native_id)).toEqual(["a".repeat(40)]);
});
