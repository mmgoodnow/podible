import { reconcileFixtureView, storeVideo, stageVideo, publishVideo, clearVideo } from "../fixtures/video-state";
import { finishFixtureVideo } from "../fixtures/pressure";
import { forMovieAdmission, forRecoveryService, forStateWrite } from "../fixtures/inputs";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { storedTvAttempt } from "../fixtures/jobs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { expect, spyOn, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs, unlinkSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication, openDatabase } from "../../src/db";
import { stagePublication } from "../../src/db/lifecycle/publications";
import { VersionStore } from "@podible/lifecycle/store";
import { bridge, historicalFixture, previousInstallation } from "../fixtures/application";
import { Database } from "bun:sqlite";
import { RecoveryService } from "../../src/media/recovery";
import { readMigrationCoverage } from "../../src/media/library-migration";
import { recoveryDigest } from "../../src/media/recovery-filesystem";
import { recoveryPreviewSchema, type RecoveryKey } from "../../src/media/recovery-types";
import { testStores } from "../fixtures/stores";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { defaultVideoQualityPolicy, type VideoFacts } from "@podible/video/quality";
import { movieViewEntries } from "../../src/movies/publication";
import { MovieRepo } from "../../src/movies/repo";
import { tvRoots, tvViewEntries } from "../../src/tv/publication";
import { TvRepo } from "../../src/tv/repo";
import { recoveryRouter } from "../../src/rpc/recovery-router";
import { handleRpcMethod } from "../../src/rpc";
import { appRouter } from "../../src/trpc";

const movie = { tmdbId: 7, title: "Owned movie", originalTitle: "Owned movie", year: 2024, overview: "Fixture",
  originalLanguage: "en", posterUrl: null, imdbId: null };
const facts = { identityVerified: true, cut: null, source: "web" as const, width: 1920, height: 1080,
  videoCodec: "h264", dynamicRange: "sdr" as const, audioLanguages: ["en"], proper: false };
const tv = { key: "tvdb:77", tvdbId: 77, tmdbId: null, title: "Owned TV", aliases: [], year: 2023, anime: false, relations: [],
  episodes: [1, 2].map((number) => ({ key: `tvdb:${770 + number}`, title: `Episode ${number}`, airDate: "2023-01-01",
    runtimeMinutes: 30, numbering: [{ scheme: "tvdb:aired", season: 1, episode: number, absolute: null }] })),
};

function acquisitionIds(db: Database, kind: "movies" | "tv") {
  return db.query<{ id: string }, [string]>(
    "SELECT id FROM lifecycle_acquisitions WHERE id LIKE ? ORDER BY id"
  ).all(kind === "movies" ? "movie:%" : "tv:%").map(row => row.id);
}

function pendingOperations(db: Database) {
  return db.query("SELECT id FROM operations WHERE status IN ('ready','waiting','running') ORDER BY id").all();
}

async function fixture(distinctIds = false) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "recovery-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = path.join(root, "movies"); settings.movies.plexViewPath = "/server/movies";
  settings.tv.managedRoot = path.join(root, "tv"); settings.tv.plexViewPath = "/server/tv";
  settings.movies.plexToken = "private-plex-key";
  repo.settings.updateSettings(settings);
  for (const kind of ["movies", "tv"] as const) await prepareVideoStorage(forStateWrite(repo), path.join(settings[kind].managedRoot, "objects"));
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "recovery", username: "recovery", isAdmin: true });
  if (distinctIds) db.exec("INSERT INTO sqlite_sequence(name,seq) VALUES('movie_target_keys',3),('tv_target_keys',4)");
  const requestedMovie = repo.movies.request(user.id, movie, defaultVideoQualityPolicy);
  const requestedTv = repo.tv.request(user.id, tv, defaultVideoQualityPolicy, tv.episodes.map((episode) => episode.key));
  const keys: RecoveryKey[] = [
    { namespace: "movie-target", id: String(requestedMovie.targetId) }, { namespace: "tv-target", id: String(requestedTv.targetId) },
  ];
  repo.retention.request(keys[1]!, { expectedRevision: 0, reason: "Explicit fixture request" });
  const inputs = forRecoveryService(repo);
  const service = new RecoveryService(inputs);
  const preview = (key: RecoveryKey) => service.preview({ targets: [key] }).resources[0]!;
  const command = (key: RecoveryKey, action: "repair-view" | "queue-acquisition", operationId = randomUUID()) =>
    ({ operationId, targets: [{ key, expectedRevision: preview(key).revision, action }] });
  const roots = (kind: "movies" | "tv") => ({ contentRoot: path.join(settings[kind].managedRoot, "objects"),
    viewRoot: path.join(settings[kind].managedRoot, "views", "plex", kind), serverViewRoot: settings[kind].plexViewPath });
  const addVersion = async (kind: "movies" | "tv", selected = true, parts = 1, movieFacts: VideoFacts = facts) => {
    const request = kind === "movies" ? requestedMovie : requestedTv;
    const acquisition = kind === "movies"
      ? queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition
      : storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial" }).primary!).acquisition;
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`, canonical = path.join(roots(kind).contentRoot, relativePath);
    await fs.mkdir(path.dirname(canonical), { recursive: true }); await fs.writeFile(canonical, "verified fixture bytes");
    const file = { id, relativePath, sizeBytes: 22, probe: {} };
    const files = [file];
    for (let i = 1; i < parts; i++) {
      const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`;
      const member = path.join(roots(kind).contentRoot, relativePath);
      await fs.mkdir(path.dirname(member), { recursive: true });
      await fs.writeFile(member, "verified fixture bytes");
      files.push({ ...file, id, relativePath });
    }
    const versionId = kind === "movies" ? storeVideo(repo.movies, acquisition.id, movieFacts, files)
      : storeVideo(repo.tv, acquisition.id, { identityVerified: true }, files.map(member => ({ ...member, episodeIds: requestedTv.episodeIds })));
    if (kind === "movies") {
      if (selected) publishFixtureMovie(repo.movies, request.targetId, versionId, repo.movies.target(request.targetId)!.revision);
      finishFixtureVideo(repo, "movie", acquisition.id);
      if (selected) await reconcileFixtureView(repo.movies, roots(kind));
    } else {
      if (selected) {
        const revision = repo.tv.target(request.targetId)!.revision;
        stageVideo(repo.tv, request.targetId, versionId, revision); publishVideo(repo.tv, request.targetId, versionId, revision, {verified:requestedTv.episodeIds.map(id=>"tv:"+request.targetId+":"+id)});
        clearVideo(repo.tv, request.targetId, versionId);
      }
      finishFixtureVideo(repo, "tv", acquisition.id);
      if (selected) await reconcileFixtureView(repo.tv, tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath));
    }
    const entry = selected ? (kind === "movies" ? movieViewEntries(repo.movies, roots(kind)) : tvViewEntries(repo.tv, roots(kind)))[0]! : null;
    return { canonical, file, versionId, acquisitionId: (kind === "movies" ? "movie:" : "tv:") + acquisition.id, view: entry ? path.join(roots(kind).viewRoot, entry.relativePath) : null };
  };
  return { root, db, repo, inputs, service, settings, user, requestedMovie, requestedTv, keys, roots, preview, command, addVersion,
    async [Symbol.asyncDispose]() { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}
const codes = (resource: { reasons: { code: string }[] }) => resource.reasons.map((reason) => reason.code);

test("recovery pages and migration coverage preserve selected movie and TV identities across restart", async () => {
  await using f = await fixture(true);
  await f.addVersion("movies");
  await f.addVersion("tv");
  using db = openDatabase(path.join(f.root,"app.sqlite"));
  const repo = testStores(db);
  expect(repo.readRecoveryInventory({ namespace: "movie-target" }).targetIds).toEqual([4]);
  expect(repo.readRecoveryInventory({ namespace: "tv-target" }).targetIds).toEqual([5]);
  expect(readMigrationCoverage(db, "radarr", [movie.tmdbId])).toEqual([{ catalogId: movie.tmdbId, candidates: 1, recordedFiles: 1 }]);
  expect(readMigrationCoverage(db, "sonarr", [tv.tvdbId])).toEqual([{ catalogId: tv.tvdbId, candidates: 1, recordedFiles: 2 }]);
});

test("read-only inventory keeps cross-domain target/request IDs separate and never creates intent/settings", async () => {
  await using f = await fixture();
  expect(f.keys[0]!.id).toBe(f.keys[1]!.id);
  const before = f.db.query("SELECT total_changes() AS n").get();
  const preview = f.service.preview({ targets: f.keys });
  expect(recoveryPreviewSchema.parse(preview)).toEqual(preview);
  expect(preview.resources.map((resource) => resource.requestIds[0]!.namespace)).toEqual(["movie-request", "tv-request"]);
  expect(preview.resources.map((resource) => resource.action)).toEqual(["queue-acquisition", "queue-acquisition"]);
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  expect(JSON.stringify(preview)).not.toContain("private-plex-key");
  f.db.exec("DELETE FROM settings; DELETE FROM retention_events; DELETE FROM retention_resources");
  const absent = f.db.query("SELECT total_changes() AS n").get();
  expect(f.preview(f.keys[0]!).action).toBe("blocked");
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(absent);
  expect(f.repo.settings.readSettings()).toBeNull();
});

test("an unavailable TV mount with no Plex path keeps its catalog title without authorizing recovery", async () => {
  await using f = await fixture();
  const key = f.keys[1]!;
  f.settings.tv.managedRoot = path.join(f.root, "unavailable-tv-mount");
  f.settings.tv.plexViewPath = "";
  f.repo.settings.updateSettings(f.settings);
  const before = f.db.query("SELECT total_changes() AS n").get();
  const [resource] = f.service.inventory({ namespace: "tv-target" }).resources;
  expect(resource).toMatchObject({
    key, title: tv.title, action: "blocked", mount: { state: "unavailable" },
    canonical: { state: "unknown" }, view: { state: "unknown" },
  });
  expect(codes(resource!)).toContain("mount-unavailable");
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  expect(f.service.recover(f.command(key, "queue-acquisition")).results[0]).toMatchObject({ status: "blocked", jobIds: [] });
  expect(acquisitionIds(f.db, "tv")).toHaveLength(0);
  await expect(fs.stat(f.settings.tv.managedRoot)).rejects.toMatchObject({ code: "ENOENT" });
});

for (const [kind, index] of [["movies", 0], ["tv", 1]] as const) {
  test(`${kind}: surviving selected bytes repair only missing declarative links, with durable replay`, async () => {
    await using f = await fixture();
    const version = await f.addVersion(kind);
    await fs.unlink(version.view!);
    const key = f.keys[index]!;
    expect(f.preview(key)).toMatchObject({ action: "repair-view", canonical: { state: "present" }, view: { state: "missing" } });
    const bytes = await fs.readFile(version.canonical);
    const before = f.repo.retention.get(key);
    const command = f.command(key, "repair-view");
    const result = f.service.recover(command);
    expect(result.results[0]!.status).toBe("repaired");
    expect(await fs.realpath(version.view!)).toBe(version.canonical);
    expect(await fs.readFile(version.canonical)).toEqual(bytes);
    expect(f.repo.retention.get(key)).toEqual(before);
    const reopenedDb = openDatabase(path.join(f.root, "app.sqlite"));
    try {
      expect(new RecoveryService(forRecoveryService(testStores(reopenedDb))).recover(command)).toEqual(result);
    } finally { reopenedDb.close(); }
    expect(acquisitionIds(f.db, kind)).toEqual([version.acquisitionId]);
    expect(f.preview(key).action).toBe("none");
  });

  test(`${kind}: missing/replaced markers block, never initialize an empty mount or queue a download`, async () => {
    await using f = await fixture();
    const key = f.keys[index]!, command = f.command(key, "queue-acquisition");
    const marker = path.join(f.roots(kind).contentRoot, ".podible-content.json");
    await fs.unlink(marker);
    expect(f.preview(key)).toMatchObject({ action: "blocked", mount: { state: "unavailable" }, canonical: { state: "unknown" } });
    expect(f.service.recover(command).results[0]!.status).toBe("blocked");
    await expect(fs.stat(marker)).rejects.toMatchObject({ code: "ENOENT" });
    await fs.writeFile(marker, JSON.stringify({ id: randomUUID() }));
    expect(codes(f.preview(key))).toContain("mount-unavailable");
    expect(f.service.recover(f.command(key, "queue-acquisition")).results[0]!.status).toBe("blocked");
    expect(acquisitionIds(f.db, kind)).toHaveLength(0);
  });

  for (const status of ["staged","active","incomplete"]) test(`${kind}: album publication blocks single-catalog loss recovery (${status})`, async () => {
    await using f = await fixture();
    const version = await f.addVersion(kind), key = f.keys[index]!;
    await fs.unlink(version.canonical);
    expect(f.preview(key).action).toBe("queue-acquisition");
    const command = f.command(key, "queue-acquisition");
    f.db.transaction(() => {
      f.db.exec(`INSERT INTO lifecycle_works VALUES('album:1','album');
        INSERT INTO lifecycle_items VALUES('track:1','album:1','track','default')`);
      const store = new VersionStore(f.db);
      store.record({ id:"mix:1", acquisitionId:null, createdAt:new Date().toISOString(),
        items:[{ itemId:"track:1", files:[{ id:"managed:" + version.file.id, sequence:0 }] }] });
      if (status === "active") store.publish("track:1","mix:1");
      else {
        store.ensureScope("album:1");
        store.begin("album:1",0,"now","mix:1",["track:1"]);
        if (status === "incomplete") f.db.run("DELETE FROM lifecycle_publications WHERE scope='album:1'");
      }
    })();
    expect(codes(f.preview(key))).toContain("loss-invalidation-blocked");
    expect(f.service.recover(command).results[0]!.status).toBe("blocked");
    expect(f.db.query("SELECT * FROM media_content_losses").all()).toEqual([]);
    expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  });

  test(`${kind}: lost selected canonical bytes invalidate selection and atomically queue replacement without losing demand`, async () => {
    await using f = await fixture();
    const version = await f.addVersion(kind), key = f.keys[index]!;
    await fs.unlink(version.canonical);
    const resource = f.preview(key);
    expect(resource.canonical.state).toBe("missing");
    expect(resource.action).toBe("queue-acquisition");
    const command = f.command(key, "queue-acquisition"), result = f.service.recover(command);
    expect(result.results[0]!.status).toBe("queued");
    expect(f.service.recover(command)).toEqual(result);
    if (kind === "tv") {
      expect(f.repo.tv.missingEpisodes(f.requestedTv.requestId)).toHaveLength(2);
      expect(() => stageVideo(f.repo.tv, f.requestedTv.targetId, version.versionId)).toThrow("confirmed missing");
    } else {
      expect(f.repo.movies.target(f.requestedMovie.targetId)!.active_version_id).toBeNull();
      expect(() => publishVideo(f.repo.movies, f.requestedMovie.targetId, version.versionId, 2, {verified:["movie:"+f.requestedMovie.targetId]})).toThrow("confirmed missing");
      expect(() => stageVideo(f.repo.movies, f.requestedMovie.targetId, version.versionId)).toThrow("confirmed missing");
    }
    const replacements = acquisitionIds(f.db, kind)
      .filter(id => id !== version.acquisitionId);
    expect(replacements).toHaveLength(1);
    expect(result.results[0]!.acquisitionIds).toEqual(replacements);
    expect(f.repo.retention.get(key)).toMatchObject({ desiredPresence: "present", actualPresence: "missing" });
    expect(f.db.query("SELECT file_id FROM media_content_losses").all()).toEqual([{ file_id: version.file.id }]);
    expect(kind === "movies" ? f.repo.movies.version(version.versionId) : f.repo.tv.version(version.versionId)).not.toBeNull();
  });

  test(`${kind}: intentional eviction and withdrawal never create new demand`, async () => {
    await using f = await fixture();
    const key = f.keys[index]!;
    const intent = f.repo.retention.get(key)!;
    f.repo.retention.evict(key, { expectedRevision: intent.revision, reason: "Explicit fixture eviction" });
    expect(codes(f.preview(key))).toContain("intentional-eviction");
    expect(f.service.recover(f.command(key, "queue-acquisition")).results[0]!.status).toBe("blocked");
    expect(f.repo.retention.get(key)!.desiredPresence).toBe("evicted");
    f.repo.retention.request(key, { expectedRevision: intent.revision + 1, reason: "Explicit re-request" });
    if (kind === "movies") f.repo.movies.withdrawRequest(f.requestedMovie.requestId);
    else f.repo.tv.withdrawRequest(f.requestedTv.requestId);
    expect(codes(f.preview(key))).toContain("no-active-requests");
  });

  test(`${kind}: a lost empty view tree is rebuilt without touching canonical bytes`, async () => {
    await using f = await fixture();
    const version = await f.addVersion(kind);
    const bytes = await fs.readFile(version.canonical);
    await fs.rm(f.roots(kind).viewRoot, { recursive: true });
    expect(f.service.recover(f.command(f.keys[index]!, "repair-view")).results[0]!.status).toBe("repaired");
    expect(await fs.readFile(version.canonical)).toEqual(bytes);
    expect(await fs.realpath(version.view!)).toBe(version.canonical);
  });
}

test("supported unselected movie/TV recovery atomically queues existing acquisitions/outbox and retains all IDs", async () => {
  await using f = await fixture();
  const requests = [f.repo.movies.requestById(f.requestedMovie.requestId), f.repo.tv.requestById(f.requestedTv.requestId)];
  const intents = f.keys.map((key) => f.repo.retention.get(key));
  const command = { operationId: randomUUID(), targets: f.keys.map((key) => ({ key, expectedRevision: f.preview(key).revision, action: "queue-acquisition" as const })) };
  const result = f.service.recover(command);
  expect(result.results.map((row) => row.status)).toEqual(["queued", "queued"]);
  expect(f.repo.movies.acquisitions(f.requestedMovie.targetId)).toHaveLength(1);
  expect(f.repo.tv.acquisitions(f.requestedTv.targetId)[0]).toMatchObject({ request_id: f.requestedTv.requestId, reason: "recovery" });
  expect(pendingOperations(f.db)).toHaveLength(2);
  expect(result.results.flatMap(row => row.acquisitionIds)).toEqual([...acquisitionIds(f.db, "movies"), ...acquisitionIds(f.db, "tv")]);
  expect([f.repo.movies.requestById(f.requestedMovie.requestId), f.repo.tv.requestById(f.requestedTv.requestId)]).toEqual(requests);
  expect(f.keys.map((key) => f.repo.retention.get(key))).toEqual(intents);
  expect(f.service.recover(command)).toEqual(result);
  expect(pendingOperations(f.db)).toHaveLength(2);
  expect(codes(f.preview(f.keys[0]!))).toContain("active-acquisition");
  expect(codes(f.preview(f.keys[1]!))).toContain("active-acquisition");
  const conflict = { ...command, targets: command.targets.slice(0, 1) };
  expect(codes(f.service.recover(conflict).results[0]!)).toContain("operation-conflict");
});

test("a mixed confirmed-loss batch can be read back and resumed after a partial commit and reconnect", async () => {
  await using f = await fixture();
  const lostMovie = await f.addVersion("movies"), lostTv = await f.addVersion("tv");
  await fs.unlink(lostMovie.canonical); await fs.unlink(lostTv.canonical);
  const { resources } = f.service.preview({ targets: f.keys });
  expect(resources.map(({ canonical, action }) => [canonical.state, action]))
    .toEqual([["missing", "queue-acquisition"], ["missing", "queue-acquisition"]]);
  const command = { operationId: randomUUID(), targets: resources.map(({ key, revision }) =>
    ({ key, expectedRevision: revision, action: "queue-acquisition" as const })) };
  f.db.exec(`CREATE TRIGGER fail_second_recovery BEFORE INSERT ON operations
    WHEN NEW.kind='tv_reconcile'
    BEGIN SELECT RAISE(ABORT,'second target outbox failure'); END`);
  expect(() => f.service.recover(command)).toThrow("second target outbox failure");
  expect(f.db.query("SELECT file_id FROM media_content_losses").all()).toEqual([{ file_id: lostMovie.file.id }]);
  expect(pendingOperations(f.db)).toHaveLength(2);
  expect(f.repo.tv.activeEpisodes(f.requestedTv.targetId)).toHaveLength(2);
  f.db.exec("DROP TRIGGER fail_second_recovery");

  using reopened = openDatabase(path.join(f.root, "app.sqlite"));
  const repo = testStores(reopened), inputs = forRecoveryService(repo), service = new RecoveryService(inputs);
  const readInventory = inputs.readRecoveryInventory;
  const read = spyOn(inputs, "readRecoveryInventory").mockImplementation(input => {
    if (input.namespace === "movie-target") throw new Error("a committed target must not be inspected again");
    return readInventory(input);
  });
  try {
    const before = reopened.query("SELECT total_changes() AS n").get();
    const recorded = service.operation({});
    expect(recorded).toMatchObject({ status: "recorded", command, receipts: [{ key: f.keys[0], status: "queued" }] });
    if (recorded.status !== "recorded") throw new Error("Expected the stored command");
    expect(service.operation({ operationId: recorded.command.operationId })).toEqual(recorded);
    expect(read).not.toHaveBeenCalled();
    expect(reopened.query("SELECT total_changes() AS n").get()).toEqual(before);

    const resumed = service.recover(recorded.command);
    expect(resumed.results.map(result => result.status)).toEqual(["queued", "queued"]);
    expect(resumed.results[0]).toEqual(recorded.receipts[0]);
    expect(pendingOperations(repo.db)).toHaveLength(4);
    expect(reopened.query("SELECT file_id FROM media_content_losses ORDER BY namespace").all())
      .toEqual([{ file_id: lostMovie.file.id }, { file_id: lostTv.file.id }]);
    expect(service.operation({})).toEqual({ status: "recorded", command, receipts: resumed.results });
    expect(service.recover(recorded.command)).toEqual(resumed);
    expect(pendingOperations(repo.db)).toHaveLength(4);
  } finally { read.mockRestore(); }
});

test("digest-only recovery bindings fail closed even for the original exact command", async () => {
  await using f = await fixture();
  expect(f.service.operation({})).toEqual({ status: "not-found", operationId: null });
  const command = f.command(f.keys[0]!, "queue-acquisition"), key = `recovery-operation:${command.operationId}`;
  const previous = f.command(f.keys[1]!, "queue-acquisition");
  const receipt = {
    key: f.keys[0]!, revision: command.targets[0]!.expectedRevision, status: "queued" as const, jobIds: [42], reasons: [],
  };
  const file = historicalFixture();
  const old = new Database(file);
  const seed = (key:string, value:unknown) => old.run(
    "INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,'fixture')", [key,JSON.stringify(value)]);
  seed("recovery-operation-index", [previous.operationId, command.operationId]);
  seed(key, { descriptor: recoveryDigest(command.targets) });
  seed(`${key}:movie-target:${f.keys[0]!.id}`, receipt);
  seed(`recovery-operation:${previous.operationId}`, {descriptor:recoveryDigest(previous.targets), targets:previous.targets});
  const previousKey = `recovery-operation:${previous.operationId}:tv-target:${f.keys[1]!.id}`;
  const previousReceipt = {key:f.keys[1]!, revision:previous.targets[0]!.expectedRevision, status:"queued" as const, jobIds:[41], reasons:[]};
  seed(previousKey, {...previousReceipt, revision:"f".repeat(64)});
  old.close();
  expect(() => bridge(file)).toThrow("Missing, mismatched or completed recovery target");
  {
    using intact = new Database(file);
    expect(intact.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[38]]);
    expect(intact.run("UPDATE app_state SET value_json=? WHERE key=?", [JSON.stringify(previousReceipt),previousKey]).changes).toBe(1);
  }
  bridge(file);
  // The archived worker converts the digest-only binding. Its recovery tables
  // are unchanged in revision 61, the supported source for the current upgrade.
  const source = path.join(f.root,"previous.sqlite");
  previousInstallation(source);
  using db = new Database(source);
  db.run("ATTACH DATABASE ? AS legacy", [file]);
  expect(db.query("SELECT key FROM legacy.app_state WHERE key GLOB 'recovery-operation*'").all()).toEqual([]);
  db.exec(`INSERT INTO lifecycle_recovery_operations SELECT * FROM legacy.lifecycle_recovery_operations;
    INSERT INTO lifecycle_recovery_targets SELECT * FROM legacy.lifecycle_recovery_targets;
    DETACH DATABASE legacy;`);
  initializeApplication(db);
  const repo = testStores(db), service = new RecoveryService(forRecoveryService(repo));
  expect(service.operation({operationId:previous.operationId})).toEqual({status:"recorded",command:previous,receipts:[previousReceipt]});
  expect(service.recover(previous).results).toEqual([previousReceipt]);
  const wrong = { ...command, targets: [{ ...command.targets[0]!, expectedRevision: "f".repeat(64) }] };
  const before = db.query("SELECT total_changes() AS n").get();
  expect(() => service.operation({})).toThrow("Invalid stored recovery targets");
  expect(() => service.operation({operationId:command.operationId})).toThrow("Invalid stored recovery targets");
  expect(() => service.recover(wrong)).toThrow("Invalid stored recovery targets");
  expect(() => service.recover(command)).toThrow("Invalid stored recovery targets");
  expect(() => repo.jobs.transaction(() => repo.recoveryCommands.bind(command))).toThrow("Invalid stored recovery targets");
  expect(db.query("SELECT total_changes() AS n").get()).toEqual(before);
  expect(pendingOperations(repo.db)).toHaveLength(0);
});

test.each([
  ["missing", "DELETE FROM lifecycle_recovery_targets", "Invalid stored recovery targets"],
  ["misnumbered", "UPDATE lifecycle_recovery_targets SET position=1", "Invalid stored recovery targets"],
  ["changed", "UPDATE lifecycle_recovery_targets SET action='repair-view'", "Recovery command does not match its stored binding"],
] as const)("a %s recovery target cannot be restored by replay", async (_, damage, error) => {
  await using f = await fixture();
  const command = f.command(f.keys[0]!, "queue-acquisition");
  expect(f.inputs.transaction(() => f.inputs.recoveryCommands.bind(command))).toBe(true);
  expect(f.db.run(damage).changes).toBe(1);
  const before = f.db.query("SELECT total_changes() AS n").get();
  expect(() => f.service.operation({operationId:command.operationId})).toThrow(error);
  expect(() => f.service.recover(command)).toThrow(error);
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  expect(pendingOperations(f.db)).toHaveLength(0);
});

test("malformed acquisition IDs prevent recovery receipt replay", async () => {
  await using f = await fixture();
  const command = f.command(f.keys[0]!, "queue-acquisition");
  expect(f.service.recover(command).results[0]!.status).toBe("queued");
  expect(f.db.run(`UPDATE lifecycle_recovery_targets
    SET receipt_json=json_set(receipt_json,'$.acquisitionIds',json_array('')) WHERE operation_id=?`, [command.operationId]).changes).toBe(1);
  const before = f.db.query("SELECT total_changes() AS n").get();
  expect(() => f.service.operation({ operationId: command.operationId })).toThrow("acquisitionIds");
  expect(() => f.service.recover(command)).toThrow("acquisitionIds");
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
});

test("outbox failure rolls back acquisition, operation, and success receipt; exact operation retry remains usable", async () => {
  await using f = await fixture();
  const command = f.command(f.keys[0]!, "queue-acquisition");
  f.db.exec("CREATE TRIGGER reject_recovery_command BEFORE INSERT ON operations BEGIN SELECT RAISE(ABORT,'injected outbox outage'); END");
  expect(() => f.service.recover(command)).toThrow("injected outbox outage");
  expect(f.repo.movies.acquisitions(f.requestedMovie.targetId)).toHaveLength(0);
  expect(acquisitionIds(f.db, "movies")).toHaveLength(0);
  expect(pendingOperations(f.db)).toHaveLength(0);
  expect(f.service.operation({})).toEqual({ status: "recorded", command, receipts: [] });
  f.db.exec("DROP TRIGGER reject_recovery_command");
  expect(f.service.recover(command).results[0]!.status).toBe("queued");
  expect(pendingOperations(f.db)).toHaveLength(1);
});

for (const [kind, index] of [["movies", 0], ["tv", 1]] as const) {
  test(`${kind}: loss invalidation, tombstones, presence observation and jobs roll back together on outbox failure`, async () => {
    await using f = await fixture();
    const version = await f.addVersion(kind), key = f.keys[index]!;
    await fs.unlink(version.canonical);
    const selection = kind === "movies" ? f.repo.movies.target(f.requestedMovie.targetId) : f.repo.tv.activeEpisodes(f.requestedTv.targetId);
    const intent = f.repo.retention.get(key), command = f.command(key, "queue-acquisition");
    f.db.exec("CREATE TRIGGER reject_loss_outbox BEFORE INSERT ON operations BEGIN SELECT RAISE(ABORT,'loss outbox unavailable'); END");
    expect(() => f.service.recover(command)).toThrow("loss outbox unavailable");
    expect(kind === "movies" ? f.repo.movies.target(f.requestedMovie.targetId) : f.repo.tv.activeEpisodes(f.requestedTv.targetId)).toEqual(selection);
    expect(f.repo.retention.get(key)).toEqual(intent);
    expect(f.db.query("SELECT * FROM media_content_losses").all()).toEqual([]);
    expect(pendingOperations(f.db)).toHaveLength(0);
    f.db.exec("DROP TRIGGER reject_loss_outbox");
    expect(f.service.recover(command).results[0]!.status).toBe("queued");
    expect(pendingOperations(f.db)).toHaveLength(2);
  });
}

test("a missing file restored before command is not invalidated or reacquired", async () => {
  await using f = await fixture();
  const version = await f.addVersion("movies"), bytes = await fs.readFile(version.canonical), key = f.keys[0]!;
  await fs.unlink(version.canonical);
  const command = f.command(key, "queue-acquisition");
  await fs.writeFile(version.canonical, bytes);
  expect(codes(f.service.recover(command).results[0]!)).toContain("stale-revision");
  const recorded = f.service.operation({ operationId: command.operationId });
  expect(recorded).toEqual({ status: "recorded", command, receipts: [] });
  if (recorded.status !== "recorded") throw new Error("Expected the stored command");
  expect(codes(f.service.recover(recorded.command).results[0]!)).toContain("stale-revision");
  expect(f.repo.movies.target(f.requestedMovie.targetId)!.active_version_id).toBe(version.versionId);
  expect(f.db.query("SELECT * FROM media_content_losses").all()).toEqual([]);
});

test("TV recovery cannot claim an episode publication outside its catalog version keys", async () => {
  await using f = await fixture();
  const version = await f.addVersion("tv"), key = f.keys[1]!;
  await fs.unlink(version.canonical);
  expect(f.preview(key).action).toBe("queue-acquisition");
  const item = "tv:" + key.id + ":" + f.requestedTv.episodeIds[1];
  f.db.transaction(() => {
    const store = new VersionStore(f.db);
    store.record({ id:"independent", acquisitionId:null, createdAt:new Date().toISOString(),
      items:[{ itemId:item, files:[{ id:"managed:" + version.file.id, sequence:0 }] }] });
    store.publish(item,"independent");
  })();
  const revision = f.repo.tv.target(Number(key.id))!.revision;
  expect(() => f.repo.readRecoveryInventory({ namespace: key.namespace, targetId: Number(key.id) }))
    .toThrow("Incomplete publication links");
  expect(() => f.repo.contentLoss.invalidate(key,revision,[version.file.id],randomUUID())).toThrow("joint invalidation");
  expect(f.db.query("SELECT * FROM media_content_losses").all()).toEqual([]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("reused movie repair restores only the selecting target's link", async () => {
  await using f = await fixture();
  const version = await f.addVersion("movies");
  await f.addVersion("movies", false);
  const other = f.repo.movies.request(f.user.id, movie, {
    ...defaultVideoQualityPolicy, preferredCodecs: ["h264"],
  });
  const key = { namespace: "movie-target", id: String(other.targetId) } as const;
  expect(f.preview(key).canonical.files).toEqual([]);
  publishFixtureMovie(f.repo.movies, other.targetId, version.versionId, f.repo.movies.target(other.targetId)!.revision);
  const owner = f.repo.movies.target(f.requestedMovie.targetId);
  const selected = f.repo.movies.target(other.targetId);
  const roots = f.roots("movies");
  await reconcileFixtureView(f.repo.movies, roots);
  const link = movieViewEntries(f.repo.movies, roots).map(entry => path.join(roots.viewRoot, entry.relativePath))
    .find(file => file !== version.view)!;
  await fs.unlink(version.view!);
  await fs.unlink(link);
  const before = f.db.query("SELECT total_changes() AS n").get();
  const preview = f.preview(key);
  expect(preview).toMatchObject({ action: "repair-view", canonical: { state: "present" }, view: { state: "missing" } });
  expect(preview.canonical.files.map(file => file.id)).toEqual([version.file.id]);
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  const command = f.command(key, "repair-view");
  const result = f.service.recover(command);
  expect(result.results[0]).toMatchObject({ status: "repaired", jobIds: [] });
  expect(f.service.recover(command)).toEqual(result);
  expect(await fs.realpath(link)).toBe(version.canonical);
  await expect(fs.lstat(version.view!)).rejects.toMatchObject({ code: "ENOENT" });
  expect(f.preview(key).action).toBe("none");
  expect(f.repo.movies.target(f.requestedMovie.targetId)).toEqual(owner);
  expect(f.repo.movies.target(other.targetId)).toEqual(selected);
  expect(f.repo.movies.acquisitions(other.targetId)).toEqual([]);
});

test("loss shared by another selected target blocks single-target invalidation", async () => {
  await using f = await fixture();
  const version = await f.addVersion("movies"), key = f.keys[0]!;
  const replacement = await f.addVersion("movies", false, 1, { ...facts, source: "bluray" });
  const other = f.repo.movies.request(f.user.id, movie, { ...defaultVideoQualityPolicy, audioLanguages: ["en"] });
  publishFixtureMovie(f.repo.movies, other.targetId, version.versionId, f.repo.movies.target(other.targetId)!.revision);
  const reused = { namespace: "movie-target", id: String(other.targetId) } as const;
  const stale = f.command(reused, "repair-view");
  await fs.unlink(version.canonical);
  expect(f.service.recover(stale).results[0]!.status).toBe("blocked");
  for (const target of [key, reused]) {
    expect(codes(f.preview(target))).toContain("loss-invalidation-blocked");
    expect(f.service.recover(f.command(target, "queue-acquisition")).results[0]!.status).toBe("blocked");
  }
  const owner = f.repo.movies.target(f.requestedMovie.targetId)!;
  expect(owner.active_version_id).toBe(version.versionId);
  // Being the last selector does not transfer ownership of the lost bytes.
  publishFixtureMovie(f.repo.movies, owner.id, replacement.versionId, owner.revision);
  expect(f.preview(reused)).toMatchObject({ action: "blocked", canonical: { state: "missing" } });
  for (const action of ["repair-view", "queue-acquisition"] as const)
    expect(f.service.recover(f.command(reused, action)).results[0]!.status).toBe("blocked");
  expect(f.repo.movies.target(other.targetId)!.active_version_id).toBe(version.versionId);
  expect(f.repo.movies.target(owner.id)!.active_version_id).toBe(replacement.versionId);
  expect(acquisitionIds(f.db, "movies").sort()).toEqual([version.acquisitionId, replacement.acquisitionId].sort());
  expect(f.db.query("SELECT * FROM media_content_losses").all()).toEqual([]);
});

test("reused movie repair rejects a selection for a different movie", async () => {
  await using f = await fixture();
  const version = await f.addVersion("movies");
  const other = f.repo.movies.request(f.user.id, movie, { ...defaultVideoQualityPolicy, audioLanguages: ["en"] });
  publishFixtureMovie(f.repo.movies, other.targetId, version.versionId, f.repo.movies.target(other.targetId)!.revision);
  const different = f.repo.movies.request(f.user.id, { ...movie, tmdbId: 8 }, defaultVideoQualityPolicy);
  const key = { namespace: "movie-target", id: String(other.targetId) } as const;
  expect(f.preview(key).action).toBe("repair-view");
  f.db.run(`UPDATE movie_version_keys SET movie_id=? WHERE id=?`,
    [f.repo.movies.target(different.targetId)!.movie_id, version.versionId]);
  expect(codes(f.preview(key))).toContain("inventory-unverified");
  expect(f.service.recover(f.command(key, "repair-view")).results[0]!.status).toBe("blocked");
});

test("revision fences reject changed policy, canonical bytes, withdrawal and intent without fallback", async () => {
  await using f = await fixture();
  const key = f.keys[0]!, version = await f.addVersion("movies");
  await fs.unlink(version.view!);
  const command = f.command(key, "repair-view");
  await fs.writeFile(version.canonical, "different fixture byte");
  expect(codes(f.service.recover(command).results[0]!)).toContain("stale-revision");
  await expect(fs.lstat(version.view!)).rejects.toMatchObject({ code: "ENOENT" });
  expect(f.service.recover(f.command(key, "queue-acquisition")).results[0]!.status).toBe("blocked");
  const another = f.command(f.keys[1]!, "queue-acquisition");
  f.repo.tv.withdrawRequest(f.requestedTv.requestId);
  expect(codes(f.service.recover(another).results[0]!)).toContain("stale-revision");
  expect(acquisitionIds(f.db, "tv")).toHaveLength(0);
});

test("foreign view paths and symlinked canonical ancestors are blocked without deleting/replacing anything", async () => {
  await using f = await fixture();
  const version = await f.addVersion("movies"), key = f.keys[0]!;
  await fs.unlink(version.view!); await fs.writeFile(version.view!, "foreign bytes");
  expect(codes(f.preview(key))).toContain("view-unverified");
  expect(f.service.recover(f.command(key, "repair-view")).results[0]!.status).toBe("blocked");
  expect(await fs.readFile(version.view!, "utf8")).toBe("foreign bytes");
  const moved = `${path.dirname(version.canonical)}-moved`;
  await fs.rename(path.dirname(version.canonical), moved);
  await fs.symlink(moved, path.dirname(version.canonical));
  expect(f.preview(key).canonical.state).toBe("unknown");
  expect(codes(f.preview(key))).toContain("canonical-unverified");
});

test("surviving unselected versions are not redownloaded or falsely reported repaired", async () => {
  await using f = await fixture();
  await f.addVersion("movies", false); await f.addVersion("tv", false);
  for (const key of f.keys) {
    expect(codes(f.preview(key))).toContain("unsupported-repair");
    expect(f.service.recover(f.command(key, "queue-acquisition")).results[0]!.status).toBe("blocked");
  }
});

test("target-scoped recovery remains usable beyond 5000 unrelated TV episodes", async () => {
  await using f = await fixture();
  f.db.exec(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<6000)
    INSERT INTO tv_episodes(episode_key,metadata_json,updated_at) SELECT 'unrelated:'||i,'{}','fixture' FROM n`);
  const noGlobalReads = spyOn(f.repo, "retentionInventory").mockImplementation(() => { throw new Error("Global scan forbidden"); });
  try {
    expect(f.preview(f.keys[1]!).action).toBe("queue-acquisition");
    expect(f.service.inventory({ namespace: "tv-target", limit: 1 }).resources).toHaveLength(1);
    expect(f.service.recover(f.command(f.keys[1]!, "queue-acquisition")).results[0]!.status).toBe("queued");
  } finally { noGlobalReads.mockRestore(); }
});

test("inspect uses bounded snapshot acquisitions/publications and never global domain accessors", async () => {
  await using f = await fixture();
  const movieVersion = await f.addVersion("movies"), tvVersion = await f.addVersion("tv");
  using movieViews = spyOn(f.inputs.movies, "publicationViewRows");
  using tvViews = spyOn(f.inputs.tv, "publicationViewRows");
  const movieSpies = (["acquisitions", "targets", "requests"] as const).map((method) =>
    spyOn(MovieRepo.prototype, method).mockImplementation(() => { throw new Error(`Forbidden movie ${method} read`); }));
  const tvSpies = (["acquisitions", "targets", "requests", "entries"] as const).map((method) =>
    spyOn(TvRepo.prototype, method).mockImplementation(() => { throw new Error(`Forbidden TV ${method} read`); }));
  try {
    expect(f.service.preview({ targets: f.keys }).resources.map((resource) => resource.action)).toEqual(["none", "none"]);
    f.repo.jobs.transaction(() => {
      stagePublication(f.db, "movie", f.requestedMovie.targetId, movieVersion.versionId, 1);
      stagePublication(f.db, "tv", f.requestedTv.targetId, tvVersion.versionId, 1);
    });
    for (const resource of f.service.preview({ targets: f.keys }).resources) {
      expect(resource.action).toBe("blocked");
      expect(codes(resource)).toContain("active-publication");
    }
    for (const spy of [...movieSpies, ...tvSpies]) expect(spy).not.toHaveBeenCalled();
    expect(movieViews.mock.calls).toEqual([[f.requestedMovie.targetId, false], [f.requestedMovie.targetId, false]]);
    expect(tvViews.mock.calls).toEqual([[f.requestedTv.targetId, false], [f.requestedTv.targetId, false]]);
  } finally {
    for (const spy of [...movieSpies, ...tvSpies]) spy.mockRestore();
  }
});

test("the short writer fence excludes another WAL writer before filesystem effects", async () => {
  await using f = await fixture();
  const version = await f.addVersion("movies"); await fs.unlink(version.view!);
  const command = f.command(f.keys[0]!, "repair-view");
  const other = openDatabase(path.join(f.root, "app.sqlite")); other.exec("PRAGMA busy_timeout=0");
  const transaction = f.inputs.transaction, read = f.inputs.readRecoveryInventory;
  let inside = false, checked = false;
  const transactionSpy = spyOn(f.inputs, "transaction").mockImplementation((action) => transaction(() => {
    const prior = inside; inside = true;
    try { return action(); } finally { inside = prior; }
  }));
  const readSpy = spyOn(f.inputs, "readRecoveryInventory").mockImplementation((input) => {
    if (inside && input.fence) {
      checked = true;
      expect(() => other.query("UPDATE retention_resources SET desired_presence='evicted' WHERE namespace='movie-target'").run()).toThrow(/locked|busy/i);
    }
    return read(input);
  });
  try {
    expect(f.service.recover(command).results[0]!.status).toBe("repaired");
    expect(checked).toBe(true);
    expect(f.repo.retention.get(f.keys[0]!)!.desiredPresence).toBe("present");
  } finally { readSpy.mockRestore(); transactionSpy.mockRestore(); other.close(); }
});

test("writer fence never performs full inspection and has one targeted read, no view/domain renderer", async () => {
  await using f = await fixture();
  const version = await f.addVersion("movies"); await fs.unlink(version.view!);
  const command = f.command(f.keys[0]!, "repair-view");
  const transaction = f.inputs.transaction, read = f.inputs.readRecoveryInventory;
  let inside = false, targeted = 0; const elapsed: number[] = [];
  const transactionSpy = spyOn(f.inputs, "transaction").mockImplementation((action) => transaction(() => {
    const prior = inside, start = performance.now(); inside = true;
    try { return action(); } finally { inside = prior; elapsed.push(performance.now() - start); }
  }));
  const readSpy = spyOn(f.inputs, "readRecoveryInventory").mockImplementation((input) => { if (inside) targeted++; return read(input); });
  const inspectSpy = spyOn(f.service as any, "inspect");
  try {
    expect(f.service.recover(command).results[0]!.status).toBe("repaired");
    expect(targeted).toBe(1);
    expect(inspectSpy).toHaveBeenCalledTimes(1);
    expect(Math.max(...elapsed)).toBeLessThan(250);
  } finally { readSpy.mockRestore(); transactionSpy.mockRestore(); inspectSpy.mockRestore(); }
});

async function repairHistory(f: Awaited<ReturnType<typeof fixture>>, count: number) {
  const movie = await f.addVersion("movies");
  const key = f.keys[0]!;
  await fs.unlink(movie.view!);
  const command = f.command(key, "repair-view");
  const result = f.service.recover(command);
  expect(result.results[0]!.status).toBe("repaired");
  for (let i = 1; i < count; i++) {
    await fs.unlink(movie.view!);
    const next = f.service.recover({ ...command, operationId: randomUUID() });
    expect(next.results).toEqual(result.results);
  }
  expect(await fs.realpath(movie.view!)).toBe(movie.canonical);
  await fs.unlink(movie.view!);
  return { movie, command, result };
}

test("S5 recovery remains usable beyond 256 commands", async () => {
  await using f = await fixture();
  const first = f.command(f.keys[1]!, "queue-acquisition");
  const queued = f.service.recover(first);
  expect(queued.results[0]!.status).toBe("queued");
  const { movie } = await repairHistory(f, 255);
  const rpc = appRouter.createCaller(rpcContext(f.repo, rpcToken(f.repo, f.user.id), { startTime: 0 })).recovery;
  const command = f.command(f.keys[0]!, "repair-view");
  const result = await rpc.recover(command);
  expect(result.results[0]!.status).toBe("repaired");
  expect(await fs.realpath(movie.view!)).toBe(movie.canonical);
  expect(await rpc.operation({})).toEqual({ status: "recorded", command, receipts: result.results });
  expect(await rpc.recover(first)).toEqual(queued);
  expect(acquisitionIds(f.db, "tv")).toHaveLength(1);
}, 30000);

test("S5 historical replay cannot repeat a repair", async () => {
  await using f = await fixture();
  const { movie, command, result } = await repairHistory(f, 257);
  using db = openDatabase(path.join(f.root, "app.sqlite"));
  const service = new RecoveryService(forRecoveryService(testStores(db)));
  const fresh = f.command(f.keys[0]!, "repair-view");
  expect(fresh.targets).toEqual(command.targets);
  expect(service.operation({ operationId: command.operationId })).toEqual({ status: "recorded", command, receipts: result.results });
  expect(service.recover(command)).toEqual(result);
  await expect(fs.lstat(movie.view!)).rejects.toMatchObject({ code: "ENOENT" });
  const wrong = f.command(f.keys[1]!, "queue-acquisition", command.operationId);
  expect(codes(service.recover(wrong).results[0]!)).toContain("operation-conflict");
  expect(service.recover(fresh).results).toEqual(result.results);
  expect(await fs.realpath(movie.view!)).toBe(movie.canonical);
}, 30000);

test("a small repair reuses unchanged ownership in a large manifest but cannot rewrite it", async () => {
  await using f = await fixture();
  const movie = await f.addVersion("movies");
  const key = f.keys[0]!;
  const root = f.roots("movies").viewRoot;
  const marker = path.join(root, ".podible-view.json");
  const manifest = JSON.parse(await fs.readFile(marker, "utf8"));
  for (let i = 0; i < 5100; i++) manifest.files[`other/${i}.mkv`] = [`files/${i}.mkv`];
  await fs.writeFile(marker, JSON.stringify(manifest));
  const before = await fs.stat(marker);
  expect(before.size).toBeGreaterThan(65536);
  await fs.unlink(movie.view!);
  const command = f.command(key, "repair-view");
  const pending = path.join(root, ".podible-view-pending.json");
  const { bind } = f.inputs.recoveryCommands;
  using change = spyOn(f.inputs.recoveryCommands, "bind").mockImplementationOnce(batch => {
    const accepted = bind(batch);
    writeFileSync(pending, "{}");
    return accepted;
  });
  expect(codes(f.service.recover(command).results[0]!)).toContain("stale-revision");
  expect(change).toHaveBeenCalledTimes(1);
  await expect(fs.lstat(movie.view!)).rejects.toMatchObject({ code: "ENOENT" });
  await fs.unlink(pending);
  expect(f.service.recover(command).results[0]!.status).toBe("repaired");
  expect(await fs.realpath(movie.view!)).toBe(movie.canonical);
  expect((await fs.stat(marker)).ino).toBe(before.ino);
  await fs.unlink(movie.view!);
  delete manifest.files[path.relative(root, movie.view!)];
  await fs.writeFile(marker, JSON.stringify(manifest));
  expect(codes(f.preview(key))).toContain("mutation-limit");
  await expect(fs.lstat(movie.view!)).rejects.toMatchObject({ code: "ENOENT" });
});

test("mutation file limits block before holding a writer for a large selected movie", async () => {
  await using f = await fixture();
  const selected = await f.addVersion("movies", true, 21);
  await fs.unlink(selected.view!);
  const key = f.keys[0]!;
  expect(f.preview(key).canonical.files).toHaveLength(21);
  expect(codes(f.preview(key))).toContain("mutation-limit");
  expect(f.service.recover(f.command(key, "repair-view")).results[0]!.status).toBe("blocked");
  expect(acquisitionIds(f.db, "movies")).toEqual([selected.acquisitionId]);
});

test("evidence changing during preview cannot be blessed by the final fresh fence", async () => {
  await using f = await fixture();
  const selected = await f.addVersion("movies"); await fs.unlink(selected.view!);
  const read = f.inputs.readRecoveryInventory;
  let removed = false;
  const readSpy = spyOn(f.inputs, "readRecoveryInventory").mockImplementation((input) => {
    if (input.fence && !removed) { removed = true; unlinkSync(selected.canonical); }
    return read(input);
  });
  try {
    const resource = f.preview(f.keys[0]!);
    expect(removed).toBe(true);
    expect(resource.action).toBe("blocked");
    expect(resource.canonical.state).toBe("unknown");
    expect(codes(resource)).toContain("stale-observation");
  } finally { readSpy.mockRestore(); }
});

test("standalone router is admin-only, bounded, strict, and preview stays read-only", async () => {
  await using f = await fixture();
  let token: string | undefined;
  const ctx = () => rpcContext(f.repo, token, { startTime: 0 });
  for (const method of Object.values(recoveryRouter.routes))
    await expect(ctx().execute<unknown, unknown>(method, {})).rejects.toMatchObject({ code: -32001 });
  token = rpcToken(f.repo, "reader");
  await expect(ctx().execute(recoveryRouter.routes.preview, { targets: f.keys })).rejects.toMatchObject({ code: -32003 });
  await expect(appRouter.createCaller(ctx()).recovery.operation({})).rejects.toMatchObject({ code: "FORBIDDEN" });
  token = rpcToken(f.repo, f.user.id);
  expect(recoveryRouter.routes.inventory.readOnly).toBe(true); expect(recoveryRouter.routes.preview.readOnly).toBe(true);
  expect(recoveryRouter.routes.recover.readOnly).toBe(false);
  expect(recoveryRouter.routes.operation.readOnly).toBe(true);
  for (const input of [{ operationId: "bad" }, { force: true }])
    await expect(ctx().execute(recoveryRouter.routes.operation, input)).rejects.toMatchObject({ code: -32602 });
  for (const params of [{ namespace: "movie-target", limit: 21 }, { namespace: "movie-request" }, { namespace: "tv-target", path: "/tmp" }])
    await expect(ctx().execute(recoveryRouter.routes.inventory, params)).rejects.toMatchObject({ code: -32602 });
  const before = f.db.query("SELECT total_changes() AS n").get();
  expect((await ctx().execute(recoveryRouter.routes.preview, { targets: f.keys })).resources).toHaveLength(2);
  const operationId = randomUUID(), empty = { status: "not-found", operationId } as const;
  expect(await appRouter.createCaller(ctx()).recovery.operation({ operationId })).toEqual(empty);
  expect(await (await handleRpcMethod("recovery.operation", { operationId }, ctx(), { readOnly: true })).json())
    .toMatchObject({ result: empty });
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
});
