import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { runMigrations } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import {
  queueMovieAcquisition,
  movieRequestView,
} from "../../src/movies/service";
import { acquireMovie } from "../../src/movies/acquisition";
import { reconcileMovies } from "../../src/movies/maintenance";
import {
  createFixtureMovieServices,
  fixtureMovie,
} from "../fixtures/movie-services";
test.each(["manual", "feed"] as const)("SIGKILL during Plex verification resumes a %s upgrade with no journal", async mode => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-crash-")));
  const filename = path.join(root, "app.sqlite");
  try {
    using db = new Database(filename);
    db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000");
    runMigrations(db);
    const repo = new BooksRepo(db);
    const settings = repo.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
    repo.updateSettings(settings);
    const user = repo.upsertUser({ provider: "local", providerUserId: mode, username: "test", isAdmin: false });
    const { targetId, requestId } = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
    const fixture = createFixtureMovieServices(root);
    const ctx = { repo, getSettings: () => repo.getSettings(), movieServices: fixture.services };
    fixture.addOffer("original", 1280);
    const initial = queueMovieAcquisition(repo, targetId, "initial").acquisition;
    await acquireMovie(ctx, repo.getJob(initial.job_id!)!, fixture.services);
    const original = repo.movies.target(targetId)!.active_version_id;
    const offer = fixture.addOffer("upgrade", 1920);
    const upgrade = queueMovieAcquisition(repo, targetId, "upgrade",
      mode === "manual" ? offer : undefined, mode === "feed" ? [offer] : undefined).acquisition;
    expect(movieRequestView(repo, requestId).download).toBeNull();
    const marker = path.join(root, "verifying");
    const child = Bun.spawn([process.execPath, path.resolve(import.meta.dir, "../fixtures/movie-sqlite-publication.ts"),
      root, String(upgrade.job_id), offer.key], { stdout: "ignore", stderr: "inherit" });
    try {
      const end = Date.now() + 10000;
      while (!await Bun.file(marker).exists()) {
        if (child.exitCode !== null || Date.now() > end) throw new Error("Upgrade did not reach verification");
        await Bun.sleep(20);
      }
    } finally { child.kill("SIGKILL"); await child.exited; }
    expect(child.signalCode).toBe("SIGKILL");
    expect(await Bun.file(marker).json()).toMatchObject({ searches: 0, snatches: 1 });
    expect(repo.movies.target(targetId)!.active_version_id).toBe(original);
    const version = repo.movies.importedVersion(upgrade.id);
    expect(version).not.toBeNull();
    const fresh = createFixtureMovieServices(root);
    await acquireMovie({ ...ctx, movieServices: fresh.services }, repo.getJob(upgrade.job_id!)!, fresh.services);
    expect(fresh.stats).toMatchObject({ searches: 0, snatches: 0, probes: 0 });
    expect(repo.movies.target(targetId)!.active_version_id).toBe(version);
    expect(repo.movies.publications()).toHaveLength(0);
    expect(await Bun.file(repo.executionDatabasePath()).exists()).toBe(false);
  } finally { await fs.rm(root, { recursive: true, force: true }); }
}, 20000);

test.each(["lost acknowledgement", "changed cache", "resume", "withdrawn", "changed ownership", "changed client location", "stalled"])(
  "restart at first movie observation without a journal: %s", async scenario => {
    const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-transfer-")));
    try {
      const filename = path.join(root, "app.sqlite");
      const fixture = createFixtureMovieServices(root);
      fixture.addOffer("selected", 1280, scenario === "stalled");
      const { services, stats } = fixture;
      const inspect = services.client.inspect;
      const ensure = services.client.ensureAdded;
      const duringAdd = scenario === "lost acknowledgement" || scenario === "changed cache";
      const run = (repo: BooksRepo, id: number) => acquireMovie({
        repo, getSettings: () => repo.getSettings(), movieServices: services,
      }, repo.getJob(id)!, services);
      let jobId: number, targetId: number, requestId: number;
      {
        using db = new Database(filename);
        runMigrations(db);
        const repo = new BooksRepo(db);
        const settings = repo.ensureSettings();
        settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
        repo.updateSettings(settings);
        const user = repo.upsertUser({ provider: "local", providerUserId: "transfer", username: "test", isAdmin: false });
        ({ targetId, requestId } = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy));
        const acquisition = queueMovieAcquisition(repo, targetId, "initial").acquisition;
        jobId = acquisition.job_id!;
        if (duringAdd) services.client.ensureAdded = async input => {
          await ensure(input);
          throw new Error("Interrupted after acceptance");
        };
        else services.client.inspect = async () => { throw new Error("Interrupted before observation"); };
        await expect(run(repo,jobId)).rejects.toThrow("Interrupted");
        const saved = JSON.parse(repo.movies.acquisition(acquisition.id)!.decision_json!);
        if (duringAdd) {
          expect(saved.adding.cache.infoHash).toBe([...fixture.downloads.keys()][0]);
          expect(JSON.stringify(saved.adding)).not.toContain("fixture.invalid");
          expect(repo.movies.downloads(targetId)).toHaveLength(0);
        } else expect(saved.transfer.offer).toEqual({ key: "selected", title: "A Fixture Film selected" });
        expect(stats.snatches).toBe(1);
      }
      services.client.ensureAdded = ensure;
      fixture.clearOffers();
      if (scenario === "stalled") fixture.addOffer("replacement", 1920);
      else services.fetchMetainfo = async () => { throw new Error("Unexpected metadata fetch"); };
      using db = new Database(filename);
      const repo = new BooksRepo(db);
      let reads = 0;
      services.client.inspect = async ref => {
        reads++;
        const observation = await inspect(ref);
        if (scenario === "changed client location") observation.location = { rootId: "movies", relativePath: "foreign" };
        return observation;
      };
      if (scenario === "withdrawn") repo.movies.withdrawRequest(requestId);
      if (scenario === "changed ownership") db.exec("UPDATE media_torrents SET ownership_tag='Podible TV'");
      if (scenario === "changed cache") db.exec("UPDATE torrent_cache SET key='another provider'");
      if (scenario === "resume" || scenario === "stalled" || scenario === "lost acknowledgement") {
        await run(repo,jobId);
        expect(repo.movies.target(targetId)!.active_version_id).not.toBeNull();
        expect(stats.snatches).toBe(scenario === "stalled" ? 2 : 1);
        expect(stats.searches).toBe(stats.snatches);
      } else {
        await expect(run(repo,jobId)).rejects.toThrow();
        expect(reads).toBe(scenario === "changed client location" ? 1 : 0);
        expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
        expect(stats).toMatchObject({ searches: 1, snatches: 1, probes: 0, quiesces: 0 });
      }
    } finally { await fs.rm(root, { recursive: true, force: true }); }
  },
);

test("a fresh worker resumes an imported movie from SQLite alone, without searching or probing again", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-resume-")));
  const filename = path.join(root, "app.sqlite");
  const fixture = createFixtureMovieServices(root);
  fixture.addOffer("initial", 1280);
  fixture.setPlexVerified(false);
  const run = (repo: BooksRepo, id: number) => acquireMovie({
    repo, getSettings: () => repo.getSettings(), movieServices: fixture.services,
  }, repo.getJob(id)!, fixture.services);
  try {
    let jobId: number, targetId: number, acquisitionId: number;
    {
      using db = new Database(filename);
      runMigrations(db);
      const repo = new BooksRepo(db);
      const settings = repo.ensureSettings();
      settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
      repo.updateSettings(settings);
      const user = repo.upsertUser({ provider: "local", providerUserId: "resume", username: "test", isAdmin: false });
      targetId = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy).targetId;
      const acquisition = queueMovieAcquisition(repo, targetId, "initial").acquisition;
      acquisitionId = acquisition.id;
      jobId = acquisition.job_id!;
      await expect(run(repo, jobId)).rejects.toThrow("Plex");
      expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
    }
    const before = { ...fixture.stats };
    fixture.clearOffers();
    fixture.setPlexVerified(true);
    using db = new Database(filename);
    const repo = new BooksRepo(db);
    const settings = repo.getSettings();
    repo.updateSettings({ ...settings, movies: { ...settings.movies, plexViewPath: "/other" } });
    await expect(run(repo, jobId)).rejects.toThrow("saved import");
    repo.updateSettings(settings);
    const version = repo.movies.importedVersion(acquisitionId)!;
    const file = path.join(root, "objects", repo.movies.version(version)!.files[0]!.relativePath);
    await fs.rename(file, file + ".missing");
    await expect(run(repo, jobId)).rejects.toThrow();
    expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
    await fs.rename(file + ".missing", file);
    await run(repo, jobId);
    expect(repo.movies.target(targetId)!.active_version_id).toBe(version);
    expect(repo.movies.acquisition(acquisitionId)!.finished_at).not.toBeNull();
    expect(fixture.stats).toMatchObject({ searches: before.searches, snatches: before.snatches, probes: before.probes });
  } finally { await fs.rm(root, { recursive: true, force: true }); }
});

test("reconciliation does not search; explicit recovery and upgrades preserve current content", async () => {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-maintenance-")),
  );
  const db = new Database(":memory:");
  runMigrations(db);
  const repo = new BooksRepo(db);
  const settings = repo.ensureSettings();
  settings.movies = {
    ...settings.movies,
    managedRoot: root,
    plexViewPath: "/view",
  };
  repo.updateSettings(settings);
  const user = repo.upsertUser({
    provider: "local",
    providerUserId: "maintenance",
    username: "test",
    isAdmin: false,
  });
  const requested = repo.movies.request(
    user.id,
    fixtureMovie,
    settings.movies.qualityPolicy,
  );
  const fixture = createFixtureMovieServices(root);
  const ctx = {
    repo,
    getSettings: () => repo.getSettings(),
    movieServices: fixture.services,
  };
  try {
    const first = queueMovieAcquisition(
      repo,
      requested.targetId,
      "initial",
    ).acquisition;
    await acquireMovie(ctx, repo.getJob(first.job_id!)!, fixture.services);
    expect(movieRequestView(repo, requested.requestId).state).toBe("waiting-for-release");
    fixture.addOffer("available", 1280);
    const recovery = queueMovieAcquisition(
      repo,
      requested.targetId,
      "recovery",
    ).acquisition;
    expect(movieRequestView(repo, requested.requestId).state).toBe("queued");
    await acquireMovie(ctx, repo.getJob(recovery.job_id!)!, fixture.services);
    const old = repo.movies.target(requested.targetId)!.active_version_id;
    fixture.addOffer("scheduled-upgrade", 1920);
    db.query(
      "UPDATE movie_acquisitions SET created_at='2020-01-01T00:00:00.000Z'",
    ).run();
    await reconcileMovies(ctx);
    expect(repo.movies.acquisitions(requested.targetId)).toHaveLength(2);
    expect(fixture.stats.searches).toBe(2);
    const upgrade = queueMovieAcquisition(repo, requested.targetId, "upgrade").acquisition;
    expect(upgrade.reason).toBe("upgrade");
    expect(movieRequestView(repo, requested.requestId).available).toBe(true);
    await acquireMovie(ctx, repo.getJob(upgrade.job_id!)!, fixture.services);
    expect(repo.movies.target(requested.targetId)!.active_version_id).not.toBe(
      old,
    );
    await reconcileMovies(ctx);
    expect(repo.movies.acquisitions(requested.targetId)).toHaveLength(3);
    repo.movies.withdrawRequest(requested.requestId);
    await reconcileMovies(ctx);
    expect(fixture.stats.quiesces).toBe(0);
    expect(fixture.stats.removals).toBe(0);
  } finally {
    db.close();
    await fs.rm(root, { recursive: true, force: true });
  }
});
