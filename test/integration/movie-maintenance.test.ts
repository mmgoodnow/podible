import { forJobLockKeys, forMovieAdmission, forMovieRequestView, forTvAdmission } from "../fixtures/inputs";
import { historicalWriter, setJob } from "../fixtures/jobs";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { tickJob, type WorkerHost } from "../fixtures/native-worker";
import { currentEffects } from "../../src/runtime/execution-effects";
import { createAdmission } from "../../src/worker/operation-admission";
import { expect, setSystemTime, spyOn, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication, openDatabase } from "../../src/db";
import { testStores, type TestStores } from "../fixtures/stores";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import type { Movie } from "../../src/movies/types";
import {
  queueMovieAcquisition,
  movieRequestView,
} from "../../src/movies/service";
import { acquireMovie } from "../fixtures/acquisition-plans";
import { workerInvoker } from "../../src/worker/invoker";
import { jobAdmissionBlocked } from "../../src/worker/locks";
import { readConsumerCount } from "../../src/media/torrent-retirement-query";
import {
  createFixtureMovieServices,
  fixtureMovie,
} from "../fixtures/movie-services";

import { startJobs } from "../../src/runtime/persistence/jobs";

async function runReconciliation(ctx: WorkerHost) {
  const jobs = startJobs(ctx.db);
  const job = jobs.createJob({ type: "movie_reconcile", maxAttempts: 1 });
  await tickJob(ctx, job.id);
  expect(jobs.getJobStatus(job.id)).toBe("succeeded");
}

test("a reused movie belongs to its publisher, not the original downloader or a queued replacement on restart", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(),"movie-publisher-")));
  try {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot:root, plexViewPath:"/view" };
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({provider:"local",providerUserId:"publisher",username:"test"});
    const policy = settings.movies.qualityPolicy;
    const first = repo.movies.request(user.id,fixtureMovie,policy);
    const fixture = createFixtureMovieServices(root);
    const ctx = {db: repo.db,getSettings:() => settings,movieServices:fixture.services};
    fixture.addOffer("original",1280);
    const initial = queueMovieAcquisition(forMovieAdmission(repo),first.targetId,"initial").acquisition;
    await acquireMovie(ctx,repo.jobs.getJob(initial.job_id!)!,fixture.services);
    const version = repo.movies.target(first.targetId)!.active_version_id!;
    const {targetId} = repo.movies.request(user.id,fixtureMovie,{...policy,minimumPreferenceGain:policy.minimumPreferenceGain+1});
    const earlier = queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial").acquisition;
    repo.movies.decision(earlier.id,{reusedVersionId:version});
    repo.movies.stagePublication(targetId,version,earlier.id);
    repo.jobs.markJobCancelled(earlier.job_id!);
    repo.movies.abortPublication(targetId,version);
    const publisher = queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial").acquisition;
    const job = repo.jobs.getJob(publisher.job_id!)!;
    const {library} = fixture.services;
    await expect(acquireMovie(ctx,job,{...fixture.services,library:{...library,
      verify:async () => { throw new Error("Plex interrupted"); },
    }})).rejects.toThrow("Plex interrupted");
    expect(repo.movies.publicationAcquisitionId(targetId)).toBe(publisher.id);
    expect(() => repo.movies.stagePublication(targetId,version,initial.id)).toThrow("Another publication");
    repo.jobs.retryJob(earlier.job_id!);
    initializeApplication(db);
    expect(jobAdmissionBlocked(forJobLockKeys(repo),repo.jobs.getJob(earlier.job_id!)!)).toBe(true);
    repo.jobs.markJobCancelled(earlier.job_id!);
    expect(repo.movies.publicationAcquisitionId(targetId)).toBe(publisher.id);
    expect(db.query("SELECT publisher_id FROM lifecycle_publication_intents").values()).toEqual([["movie:" + publisher.id]]);
    // Two attempts reference this version. The surviving live job is not
    // evidence of which attempt staged the publication.
    db.run("UPDATE lifecycle_publication_intents SET publisher_id=NULL WHERE scope=?", ["movie:" + targetId]);
    initializeApplication(db);
    expect(() => repo.movies.publicationAcquisitionId(targetId)).toThrow("Incomplete staged publication");
    expect(jobAdmissionBlocked(forJobLockKeys(repo),job)).toBe(true);
    await expect(runReconciliation(ctx)).rejects.toThrow("Incomplete staged publications");
    expect(repo.movies.publications()).toHaveLength(1);
    db.run("UPDATE lifecycle_publication_intents SET publisher_id=? WHERE scope=?", ["movie:" + publisher.id, "movie:" + targetId]);
    expect(jobAdmissionBlocked(forJobLockKeys(repo),job)).toBe(false);
    await runReconciliation(ctx);
    expect(repo.movies.publications()).toHaveLength(1);
    repo.jobs.markJobCancelled(job.id);
    const next = queueMovieAcquisition(forMovieAdmission(repo),targetId,"recovery").acquisition;
    const contender = repo.jobs.getJob(next.job_id!)!;
    expect(jobAdmissionBlocked(forJobLockKeys(repo),contender)).toBe(true);
    db.run("UPDATE jobs SET acquisition_id=NULL WHERE id=?",[job.id]);
    await expect(runReconciliation(ctx)).rejects.toThrow("Incomplete staged publications");
    expect(jobAdmissionBlocked(forJobLockKeys(repo),contender)).toBe(true);
    db.run("UPDATE jobs SET acquisition_id=? WHERE id=?",["movie:" + publisher.id,job.id]);
    await runReconciliation(ctx);
    expect(jobAdmissionBlocked(forJobLockKeys(repo),contender)).toBe(false);
    expect(repo.movies.publications()).toEqual([]);
    expect(repo.movies.target(first.targetId)?.active_version_id).toBe(version);
    expect(repo.movies.target(targetId)?.active_version_id).toBeNull();
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { await fs.rm(root,{recursive:true,force:true}); }
});

test("staged movie reuse resumes the original publisher and version after a sibling policy upgrades", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-reuse-")));
  const filename = path.join(root, "app.sqlite");
  async function interruptAndUpgrade() {
    using db = openDatabase(filename);
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reuse", username: "test" });
    const policy = settings.movies.qualityPolicy;
    const first = repo.movies.request(user.id, fixtureMovie, policy);
    const fixture = createFixtureMovieServices(root);
    const ctx = { db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services };
    fixture.addOffer("original", 1280);
    const initial = queueMovieAcquisition(forMovieAdmission(repo), first.targetId, "initial").acquisition;
    await acquireMovie(ctx, repo.jobs.getJob(initial.job_id!)!, fixture.services);
    const original = repo.movies.target(first.targetId)!.active_version_id!;
    expect(repo.movies.version(original)?.facts.height).toBe(720);

    const { targetId } = repo.movies.request(user.id, fixtureMovie, {
      ...policy, minimumPreferenceGain: policy.minimumPreferenceGain + 1,
    });
    const publisher = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
    expect(repo.movies.publishedVersionsForMovie(first.movieId).map(v => v.id)).toEqual([original]);
    let stagedPaths: string[] = [];
    await expect(acquireMovie(ctx, repo.jobs.getJob(publisher.job_id!)!, {
      ...fixture.services,
      library: { ...fixture.services.library, verify: async (_movie:Movie, paths:string[]) => {
        stagedPaths = paths;
        throw new Error("Plex interrupted");
      } },
    })).rejects.toThrow("Plex interrupted");
    expect(repo.movies.publicationAcquisitionId(targetId)).toBe(publisher.id);
    expect(repo.movies.publications()).toMatchObject([{ target_id: targetId, version_id: original }]);

    const offer = fixture.addOffer("upgrade", 1920);
    const upgrade = queueMovieAcquisition(forMovieAdmission(repo), first.targetId, "upgrade", offer).acquisition;
    await acquireMovie(ctx, repo.jobs.getJob(upgrade.job_id!)!, fixture.services);
    const better = repo.movies.target(first.targetId)!.active_version_id!;
    expect(repo.movies.version(better)?.facts.height).toBe(1080);
    return { first, targetId, publisher, original, better, stagedPaths };
  }
  try {
    const { first, targetId, publisher, original, better, stagedPaths } = await interruptAndUpgrade();
    using db = openDatabase(filename);
    const repo = testStores(db);
    expect(repo.movies.target(targetId)?.active_version_id).toBeNull();
    expect(repo.movies.publicationAcquisitionId(targetId)).toBe(publisher.id);
    expect(repo.movies.publications()).toMatchObject([{ target_id: targetId, version_id: original }]);
    const fresh = createFixtureMovieServices(root);
    const ctx = { db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fresh.services };
    const verified: string[][] = [];
    fresh.services.library.verify = async (_movie, paths) => {
      expect(repo.movies.publicationAcquisitionId(targetId)).toBe(publisher.id);
      verified.push(paths);
      return true;
    };
    const decision = JSON.parse(repo.movies.acquisition(publisher.id)!.decision_json!);
    repo.movies.decision(publisher.id, {...decision,reusedVersionId:better});
    await expect(acquireMovie(ctx,repo.jobs.getJob(publisher.job_id!)!,fresh.services)).rejects.toThrow("Pending movie publication changed identity");
    expect(verified).toEqual([]);
    expect(repo.movies.publications()).toMatchObject([{target_id:targetId,version_id:original}]);
    expect(repo.movies.target(targetId)?.active_version_id).toBeNull();
    repo.movies.decision(publisher.id,decision);
    await acquireMovie(ctx, repo.jobs.getJob(publisher.job_id!)!, fresh.services);
    expect(verified).toEqual([stagedPaths]);
    expect(repo.movies.target(targetId)?.active_version_id).toBe(original);
    expect(repo.movies.target(first.targetId)?.active_version_id).toBe(better);
    expect(repo.movies.acquisition(publisher.id)?.finished_at).toBeTruthy();
    expect(repo.movies.publications()).toEqual([]);
    expect(fresh.stats).toMatchObject({ searches: 0, snatches: 0, probes: 0 });
  } finally { await fs.rm(root, { recursive: true, force: true }); }
});

test("a damaged sibling policy holds the original torrent without stopping other recovery", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(),"movie-policy-")));
  try {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot:root, plexViewPath:"/view" };
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({provider:"local",providerUserId:"request",username:"test"});
    const {targetId} = repo.movies.request(user.id,fixtureMovie,settings.movies.qualityPolicy);
    const fixture = createFixtureMovieServices(root);
    const ctx = {db: repo.db,getSettings:() => settings,movieServices:fixture.services};
    fixture.addOffer("original",1280);
    const initial = queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial").acquisition;
    await acquireMovie(ctx,repo.jobs.getJob(initial.job_id!)!,fixture.services);
    const source = repo.movies.downloads(targetId)[0]!;
    const binding = {key:"fixture",media:"movies" as const,label:"fixture",hash:source.native_id,
      clientId:source.client_id,directory:root,root,rootToken:null,bindingDigest:"fixture"};
    const version = repo.movies.target(targetId)!.active_version_id!;
    const policy = settings.movies.qualityPolicy;
    for (const delta of [1, 2]) {
      const sibling = repo.movies.request(user.id, fixtureMovie, {
        ...policy, minimumPreferenceGain: policy.minimumPreferenceGain + delta,
      });
      repo.movies.stagePublication(sibling.targetId, version);
    }
    const [damaged] = repo.movies.publications();
    expect(readConsumerCount(db,binding).activePublications).toBe(2);
    db.run("DELETE FROM lifecycle_publications WHERE scope=?",["movie:" + damaged!.target_id]);
    const before = fixture.stats.scans;
    await expect(runReconciliation(ctx)).rejects.toThrow("Incomplete staged publications");
    expect(fixture.stats.scans).toBeGreaterThan(before);
    expect(repo.movies.publications()).toEqual([damaged!]);
    expect(readConsumerCount(db,binding)).toMatchObject({complete:true,activePublications:1});
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { await fs.rm(root,{recursive:true,force:true}); }
});

test.each(["manual", "feed"] as const)("SIGKILL during Plex verification resumes a %s upgrade with no journal", async mode => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-crash-")));
  const filename = path.join(root, "app.sqlite");
  try {
    using db = openDatabase(filename);
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: mode, username: "test", isAdmin: false });
    const { targetId, requestId } = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
    const fixture = createFixtureMovieServices(root);
    const ctx = { db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services };
    fixture.addOffer("original", 1280);
    const initial = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
    await acquireMovie(ctx, repo.jobs.getJob(initial.job_id!)!, fixture.services);
    const original = repo.movies.target(targetId)!.active_version_id;
    const offer = fixture.addOffer("upgrade", 1920);
    const upgrade = queueMovieAcquisition(forMovieAdmission(repo), targetId, "upgrade",
      mode === "manual" ? offer : undefined, mode === "feed" ? [offer] : undefined).acquisition;
    expect(movieRequestView(forMovieRequestView(repo), requestId).download).toBeNull();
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
    // The operating system cannot release the killed worker's SQLite lease.
    expect(db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'",
      [repo.jobs.getJobExecution(upgrade.job_id!)!.run_id]).changes).toBe(1);
    expect(await Bun.file(marker).json()).toMatchObject({ searches: 0, snatches: 1 });
    expect(repo.movies.target(targetId)!.active_version_id).toBe(original);
    const version = repo.movies.importedVersion(upgrade.id);
    expect(version).not.toBeNull();
    const fresh = createFixtureMovieServices(root);
    await acquireMovie({ ...ctx, movieServices: fresh.services }, repo.jobs.getJob(upgrade.job_id!)!, fresh.services);
    expect(fresh.stats).toMatchObject({ searches: 0, snatches: 0, probes: 0 });
    expect(repo.movies.target(targetId)!.active_version_id).toBe(version);
    expect(repo.movies.publications()).toHaveLength(0);
    expect(await Bun.file(path.join(root, "execution.sqlite")).exists()).toBe(false);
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
      const run = (repo: TestStores, id: number) => acquireMovie({
        db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: services,
      }, repo.jobs.getJob(id)!, services);
      let jobId: number, targetId: number, requestId: number;
      {
        using db = openDatabase(filename);
        const repo = testStores(db);
        const settings = repo.settings.ensureSettings();
        settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
        repo.settings.updateSettings(settings);
        const user = repo.identity.upsertUser({ provider: "local", providerUserId: "transfer", username: "test", isAdmin: false });
        ({ targetId, requestId } = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy));
        const acquisition = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
        jobId = acquisition.job_id!;
        if (duringAdd) services.client.ensureAdded = async input => {
          await ensure(input);
          throw new Error("Interrupted after acceptance");
        };
        else services.client.inspect = async () => { throw new Error("Interrupted before observation"); };
        await expect(run(repo,jobId)).rejects.toThrow("Interrupted");
        const saved = JSON.parse(repo.movies.acquisition(acquisition.id)!.decision_json!);
        if (duringAdd) {
          const operation = repo.operations.get(repo.jobs.getJobExecution(jobId)!.run_id)!;
          expect(operation.stage).toBe("register");
          expect(JSON.parse(operation.state_json!).cache.infoHash).toBe([...fixture.downloads.keys()][0]);
          expect(operation.state_json).not.toContain("fixture.invalid");
          expect(saved.adding).toBeUndefined();
          expect(repo.movies.downloads(targetId)).toHaveLength(0);
        } else {
          const operation = repo.operations.get(repo.jobs.getJobExecution(jobId)!.run_id)!;
          expect(operation.stage).toBe("observe-transfer");
          expect(JSON.parse(operation.state_json!).attachment.offer).toEqual({ key: "selected", title: "A Fixture Film selected" });
        }
        expect(stats.snatches).toBe(1);
      }
      services.client.ensureAdded = ensure;
      fixture.clearOffers();
      if (scenario === "stalled") fixture.addOffer("replacement", 1920);
      else services.fetchMetainfo = async () => { throw new Error("Unexpected metadata fetch"); };
      using db = openDatabase(filename);
      const repo = testStores(db);
      let reads = 0;
      services.client.inspect = async ref => {
        reads++;
        const observation = await inspect(ref);
        if (scenario === "changed client location") observation.location = { rootId: "movies", relativePath: "foreign" };
        return observation;
      };
      if (scenario === "withdrawn") repo.movies.withdrawRequest(requestId);
      if (scenario === "changed ownership") db.exec("UPDATE lifecycle_transfers SET ownership_tag='Podible TV' WHERE registration_id IS NOT NULL");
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

test.each(["resume", "replace", "replace during review", "change transfer"])(
  "movie inspection belongs to the verified files through adoption: %s", async scenario => {
    const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-inspection-")));
    try {
      const filename = path.join(root, "app.sqlite");
      const fixture = createFixtureMovieServices(root);
      const { services, stats } = fixture;
      const offer = fixture.addOffer("original", 1920);
      const files = services.client.files;
      const review = services.decider.inspect;
      let reviews = 0;
      const replace = async () => {
        const file = (await files([...fixture.downloads.values()][0]!.ref))[0]!;
        const original = await fs.realpath(file.path);
        await fs.writeFile(original + ".replacement", Buffer.alloc((await fs.stat(original)).size));
        await fs.rename(original + ".replacement", original);
      };
      services.decider.inspect = async input => {
        reviews++;
        const result = await review(input);
        if (scenario === "replace during review") await replace();
        else services.client.files = async () => { throw new Error("Interrupted before adoption"); };
        return result;
      };
      const dispatch = (repo: TestStores) => operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: services });
      let targetId: number, jobId: number;
      {
        using db = openDatabase(filename);
        const repo = testStores(db), settings = repo.settings.ensureSettings();
        settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
        repo.settings.updateSettings(settings);
        const user = repo.identity.upsertUser({ provider: "local", providerUserId: "inspection", username: "test" });
        targetId = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy).targetId;
        const attempt = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
        jobId = attempt.job_id!;
        const tick = dispatch(repo);
        expect(await tick()).toBe(true);
        expect(repo.operations.signalTransfers("torrent:" + offer.infoHash)).toBe(1);
        if (scenario === "replace during review") {
          await expect(tick()).rejects.toThrow("video source file changed");
          expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
          expect(stats.scans).toBe(0);
          return;
        }
        await expect(tick()).rejects.toThrow("Interrupted before adoption");
        expect(repo.operations.get(repo.jobs.getJobExecution(jobId)!.run_id)?.stage).toBe("inspect");
        if (scenario === "change transfer") {
          db.run("UPDATE operations SET state_json=json_set(state_json,'$.transfer.fileId',?) WHERE id=?",
            [crypto.randomUUID(),repo.jobs.getJobExecution(jobId)!.run_id]);
        }
      }
      if (scenario === "replace") await replace();
      services.client.files = files;
      services.client.inspect = async () => { throw new Error("Repeated transfer observation"); };
      using db = openDatabase(filename);
      const repo = testStores(db);
      db.run("UPDATE operations SET due_ms=0 WHERE id=?", [repo.jobs.getJobExecution(jobId)!.run_id]);
      const tick = dispatch(repo);
      if (scenario === "resume") {
        expect(await tick()).toBe(true);
        expect(repo.movies.target(targetId)!.active_version_id).not.toBeNull();
      } else {
        await expect(tick()).rejects.toThrow(scenario === "replace" ? "video source file changed" : "inspection binding changed");
        expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
        expect(stats.scans).toBe(0);
      }
      expect(stats).toMatchObject({searches:1,snatches:1,probes:1});
      expect(reviews).toBe(1);
    } finally { await fs.rm(root, { recursive: true, force: true }); }
  },
);

for (const lostOrigin of [false,true]) test(lostOrigin
  ? "movie restart cannot reconstruct a missing source from a publication receipt"
  : "a fresh worker resumes an imported movie from SQLite alone, without searching or probing again", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-resume-")));
  const filename = path.join(root, "app.sqlite");
  const fixture = createFixtureMovieServices(root);
  fixture.addOffer("initial", 1280);
  fixture.setPlexVerified(false);
  const run = (repo: TestStores, id: number) => acquireMovie({
    db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services,
  }, repo.jobs.getJob(id)!, fixture.services);
  try {
    let jobId: number, targetId: number, acquisitionId: number;
    {
      using db = openDatabase(filename);
      const repo = testStores(db);
      const settings = repo.settings.ensureSettings();
      settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
      repo.settings.updateSettings(settings);
      const user = repo.identity.upsertUser({ provider: "local", providerUserId: "resume", username: "test", isAdmin: false });
      targetId = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy).targetId;
      const acquisition = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
      acquisitionId = acquisition.id;
      jobId = acquisition.job_id!;
      // Exhaust the budget with the three faults below, independent of the shared default.
      db.run("UPDATE jobs SET max_attempts=3 WHERE id=?", [jobId]);
      await expect(run(repo, jobId)).rejects.toThrow("Plex");
      expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
    }
    const before = { ...fixture.stats };
    fixture.clearOffers();
    fixture.setPlexVerified(true);
    using db = openDatabase(filename);
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    repo.settings.updateSettings({ ...settings, movies: { ...settings.movies, plexViewPath: "/other" } });
    await expect(run(repo, jobId)).rejects.toThrow("Pending movie publication changed identity");
    repo.settings.updateSettings(settings);
    const version = repo.movies.importedVersion(acquisitionId)!;
    if (lostOrigin) {
      const storageId = "movie:" + version;
      expect(db.run("DELETE FROM lifecycle_version_origins WHERE version_id=?", [storageId]).changes).toBe(1);
      await expect(run(repo, jobId)).rejects.toThrow("publication source");
      expect(repo.releaseHealth.versionSources(version)).toEqual([]);
      expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
      expect(fixture.stats).toMatchObject({ searches: before.searches, snatches: before.snatches, probes: before.probes });
      return;
    }
    const file = path.join(root, "objects", repo.movies.version(version)!.files[0]!.relativePath);
    // Simulate an unavailable directory without mutating the sealed file's ctime.
    const directory = path.dirname(file);
    await fs.rename(directory, directory + ".missing");
    await expect(run(repo, jobId)).rejects.toThrow("Publication content no longer matches");
    expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
    await fs.rename(directory + ".missing", directory);
    expect(repo.jobs.getJobStatus(jobId)).toBe("failed");
    repo.jobs.retryJob(jobId);
    await run(repo, jobId);
    expect(repo.movies.target(targetId)!.active_version_id).toBe(version);
    expect(repo.movies.acquisition(acquisitionId)!.finished_at).not.toBeNull();
    expect(fixture.stats).toMatchObject({ searches: before.searches, snatches: before.snatches, probes: before.probes });
  } finally { await fs.rm(root, { recursive: true, force: true }); }
});

test("an aborted movie search holds its lane until the provider actually exits", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-abort-")));
  try {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "abort", username: "test", isAdmin: false });
    const target = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy).targetId;
    const id = queueMovieAcquisition(forMovieAdmission(repo), target, "initial").acquisition.job_id!;
    const started = Promise.withResolvers<void>();
    const aborted = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let searches = 0;
    const tick = operationDispatcher({ db: repo.db, getSettings: () => settings, movieServices: {
      ...createFixtureMovieServices(root).services,
      async search() {
        if (++searches === 1) {
          const signal = currentEffects()!.signal;
          signal.addEventListener("abort", () => aborted.resolve(), { once: true });
          started.resolve();
          await release.promise;
          signal.throwIfAborted();
        }
        return { offers: [], warnings: [], deferred: [{ provider: "test", retryAt: new Date(Date.now()+60_000).toISOString() }] };
      },
    } }, { leaseMs: 600 });
    const first = tick();
    await started.promise;
    repo.jobs.markJobCancelled(id);
    repo.jobs.retryJob(id);
    await aborted.promise;
    try {
      expect(await tick()).toBe(false);
      expect(searches).toBe(1);
    } finally { release.resolve(); }
    await expect(first).rejects.toThrow("exclusive ownership");
    expect(await tick()).toBe(true);
    expect(searches).toBe(2);
    expect(repo.jobs.getJobStatus(id)).toBe("queued");
  } finally { await fs.rm(root, { recursive: true, force: true }); }
});

test("two SQLite workers serialize the same item and share writer slots across all families", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "movie-admission-"));
  try {
    const file = path.join(root, "app.sqlite");
    using db = openDatabase(file);
    using second = openDatabase(file);
    const a = testStores(db), b = testStores(second);
    const settings = a.settings.ensureSettings();
    const user = a.identity.upsertUser({ provider: "local", providerUserId: "test", username: "test", isAdmin: false });
    function request(tmdbId: number) {
      const movie = { ...fixtureMovie, tmdbId };
      const item = a.movies.request(user.id, movie, settings.movies.qualityPolicy).targetId;
      return queueMovieAcquisition(forMovieAdmission(a), item, "initial").acquisition;
    }
    const first = request(101);
    const kind = "movie_acquire";
    const id = (jobId: number) => a.jobs.getJobExecution(jobId)!.run_id;
    // Keep the SQLite leases live across workers, not a process-local reservation.
    function claim(repo: TestStores) {
      const admitted = createAdmission(repo.db,new Set())();
      if (!admitted) return null;
      admitted.release();
      return admitted.claim;
    }
    const running = claim(a)!;
    expect(running.id).toBe(id(first.job_id!));
    // An independently queued job references the same acquisition.
    const conflict = second.transaction(() => historicalWriter(second, { type: kind, acquisitionId: first.id }))();
    expect(claim(b)).toBeNull();
    const book = a.catalog.createBook({ title: "Book", author: "Author" });
    a.jobs.createJob({ type: "acquire", bookId: book.id, payload: { bookId: book.id } });
    const tv = a.tv.requestSeasons(user.id, fixtureTvEntry(), settings.movies.qualityPolicy, [1]);
    queueTvAcquisition(forTvAdmission(a), tv.requestId, "initial", tv.episodeIds);
    const itemId = "album:1:track";
    const initial = b.itemJobs.request(user.id, "album", {
      workId: "album:1", items: [{ id: itemId, format: "album-track", policyKey: "standard" }],
    });
    const { id: acquisitionId } = JSON.parse(b.jobs.getJob(initial.jobId!)!.payload_json!);
    const store = b.itemJobs.store;
    store.attach({ acquisitionId, release: { id: "release:album", provider: "test", externalId: "album" },
      transfer: { id: "transfer:album", clientId: "test", nativeId: "album" } });
    store.stage({ acquisitionId, versionId: "version:album", releaseId: "release:album", transferId: "transfer:album",
      items: [{ itemId, files: [{ id: "track", path: "/track", sizeBytes: 10 }] }] });
    store.activate("version:album", [itemId]);
    setJob(b.jobs, initial.jobId!, { status: "succeeded" });
    const item = b.itemJobs.change(initial.requestId, user.id, "upgrade");
    const album = claim(a)!;
    expect(album.kind).toBe("item_lifecycle");
    expect(claim(b)?.kind).toBe("tv_acquire");
    expect(claim(a)?.kind).toBe("acquire");
    expect(album).not.toBeNull();
    expect(album.id).toBe(id(item.jobId!));
    const other = request(102);
    expect(claim(b)).toBeNull();
    a.operations.advance(album, () => ({ to: "waiting", stage: "discover", deadline: Date.now() + 60_000 }));
    expect(claim(b)?.id).toBe(id(other.job_id!));
    request(103);
    expect(claim(a)).toBeNull();
    a.operations.advance(running, () => ({ to: "waiting", stage: "acquire", deadline: Date.now() + 60_000 }));
    expect(claim(b)?.id).toBe(id(conflict));
    expect(a.jobs.listExecutionJobs().every(job => a.jobs.getJobExecution(job.id) !== null)).toBe(true);
  } finally { await fs.rm(root, { recursive: true, force: true }); }
});

test("reconciliation does not search; explicit recovery and upgrades preserve current content", async () => {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-maintenance-")),
  );
  const db = openDatabase(":memory:");
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.movies = {
    ...settings.movies,
    managedRoot: root,
    plexViewPath: "/view",
  };
  repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({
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
    db: repo.db,
    getSettings: () => repo.settings.ensureSettings(),
    movieServices: fixture.services,
  };
  try {
    const first = queueMovieAcquisition(
      forMovieAdmission(repo),
      requested.targetId,
      "initial",
    ).acquisition;
    await acquireMovie(ctx, repo.jobs.getJob(first.job_id!)!, fixture.services);
    expect(movieRequestView(forMovieRequestView(repo), requested.requestId).state).toBe("waiting-for-release");
    fixture.addOffer("available", 1280);
    const recovery = queueMovieAcquisition(
      forMovieAdmission(repo),
      requested.targetId,
      "recovery",
    ).acquisition;
    expect(movieRequestView(forMovieRequestView(repo), requested.requestId).state).toBe("queued");
    await acquireMovie(ctx, repo.jobs.getJob(recovery.job_id!)!, fixture.services);
    const old = repo.movies.target(requested.targetId)!.active_version_id;
    fixture.addOffer("scheduled-upgrade", 1920);
    db.query(
      "UPDATE lifecycle_acquisitions SET created_at='2020-01-01T00:00:00.000Z'",
    ).run();
    await runReconciliation(ctx);
    expect(repo.movies.acquisitions(requested.targetId)).toHaveLength(2);
    expect(fixture.stats.searches).toBe(2);
    const upgrade = queueMovieAcquisition(forMovieAdmission(repo), requested.targetId, "upgrade").acquisition;
    expect(upgrade.reason).toBe("upgrade");
    expect(movieRequestView(forMovieRequestView(repo), requested.requestId).available).toBe(true);
    await acquireMovie(ctx, repo.jobs.getJob(upgrade.job_id!)!, fixture.services);
    expect(repo.movies.target(requested.targetId)!.active_version_id).not.toBe(
      old,
    );
    await runReconciliation(ctx);
    expect(repo.movies.acquisitions(requested.targetId)).toHaveLength(3);
    repo.movies.withdrawRequest(requested.requestId);
    await runReconciliation(ctx);
    expect(fixture.stats.quiesces).toBe(0);
    expect(fixture.stats.removals).toBe(0);
  } finally {
    db.close();
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("SQLite owns a movie through registration, a database reopen, a torrent wake and exact Plex verification", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "native-movie-")));
  const filename = path.join(root, "app.sqlite");
  try {
    const fixture = createFixtureMovieServices(root);
    const offer = fixture.addOffer("scheduled", 1920);
    const ensureAdded = fixture.services.client.ensureAdded;
    let adds = 0;
    fixture.services.client.ensureAdded = input => {
      adds++;
      return ensureAdded(input);
    };
    const section = "7";
    const limits = { leaseMs: 30_000 };
    let id: string, jobId: number, targetId: number;
    {
      using db = openDatabase(filename);
      const repo = testStores(db);
      const settings = repo.settings.ensureSettings();
      settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view", plexSectionId: section };
      repo.settings.updateSettings(settings);
      const user = repo.identity.upsertUser({ provider: "local", providerUserId: "native", username: "test", isAdmin: false });
      targetId = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy).targetId;
      jobId = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition.job_id!;
      expect(queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").shared).toBe(true);
      expect(repo.jobs.listExecutionJobs().every(job => repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
      id = repo.jobs.getJobExecution(jobId)!.run_id;
      await tickJob({db: repo.db,getSettings:() => repo.settings.ensureSettings(),movieServices:fixture.services},jobId,limits);
      expect(repo.operations.get(id)).toMatchObject({ stage: "observe-transfer", status: "waiting" });
    }
    fixture.clearOffers();
    let notify: (() => void) | undefined;
    const checks: string[][] = [];
    fixture.services.timing = { ...fixture.services.timing, plexAttempts: 2, plexRetryMs: 60_000 };
    fixture.services.library.verify = async (movie, paths) => {
      expect(notify).toBeDefined();
      expect(movie.tmdbId).toBe(fixtureMovie.tmdbId);
      checks.push(paths);
      if (checks.length === 1) { notify!(); return false; }
      return true;
    };
    function context(repo: TestStores): WorkerHost {
      return { db: repo.db, movieServices: fixture.services, getSettings: () => repo.settings.ensureSettings(),
        onPlexChange(subscribed:string, wake:()=>void) {
          expect(subscribed).toBe(section);
          expect(notify).toBeUndefined();
          notify = wake;
          return () => {
            expect(repo.operations.get(id)?.status).toBe("running");
            notify = undefined;
          };
        },
      };
    }
    let staged: number;
    {
      using db = openDatabase(filename);
      const repo = testStores(db);
      expect(repo.jobs.getJob(jobId)?.next_run_at).not.toBeNull();
      expect(repo.operations.signalTransfers("torrent:" + offer.infoHash)).toBe(1);
      const resume = () => tickJob(context(repo),jobId,limits);
      // Simulate another owner appearing between admission and invocation.
      db.exec(`CREATE TRIGGER takeover AFTER UPDATE OF status ON operations WHEN NEW.status='running'
        BEGIN UPDATE job_executions SET owner_token='other' WHERE run_id=NEW.id; END`);
      await expect(resume()).rejects.toThrow("exclusive ownership");
      expect(() => repo.jobs.markJobCancelled(jobId)).toThrow("another execution owner");
      db.exec("DROP TRIGGER takeover");
      db.exec("UPDATE job_executions SET owner_token=NULL");
      db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
      await resume();
      expect(notify).toBeUndefined();
      expect(checks).toHaveLength(1);
      expect(checks[0]).toHaveLength(1);
      expect(repo.operations.get(id)).toMatchObject({ stage: "verify-publication", status: "waiting", lease: null });
      expect(repo.operations.get(id)!.due_ms).toBeLessThanOrEqual(Date.now());
      expect(repo.movies.target(targetId)?.active_version_id).toBeNull();
      staged = repo.movies.publications().find(p => p.target_id === targetId)!.version_id;
    }
    using db = openDatabase(filename);
    const repo = testStores(db);
    expect(repo.operations.get(id)).toMatchObject({ stage: "verify-publication", status: "waiting", lease: null });
    expect(await operationDispatcher(context(repo))()).toBe(true);
    expect(notify).toBeUndefined();
    expect(checks).toHaveLength(2);
    expect(checks[1]).toEqual(checks[0]);
    expect(adds).toBe(1);
    expect(repo.operations.get(id)?.status).toBe("done");
    repo.operations.prune(Date.now() + 1);
    expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(repo.jobs.listActivityJobs()).toEqual([]);
    expect(repo.jobs.listExecutionJobs().every(job => repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
    expect(repo.movies.target(targetId)!.active_version_id).toBe(staged);
    expect(fixture.stats).toMatchObject({ searches: 1, snatches: 1, probes: 1, scans: 1 });
    expect(await Bun.file(path.join(root, "execution.sqlite")).exists()).toBe(false);
  } finally { await fs.rm(root,{ recursive: true, force: true }); }
});

test("a Plex wait frees the movie slot and only the matching section resumes verification", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-plex-wait-")));
  try {
    using db = openDatabase(path.join(root, "app.sqlite"));
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view", plexSectionId: "7" };
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "plex-wait", username: "test" });
    const fixture = createFixtureMovieServices(root);
    fixture.services.timing = { ...fixture.services.timing, plexAttempts: 3, plexRetryMs: 60_000 };
    const checks: { section: string; tmdbId: number; paths: string[] }[] = [];
    let subscribed: string | undefined;
    let visible = false;
    fixture.services.library.verify = async (movie, paths) => {
      expect(subscribed).toBeDefined();
      checks.push({ section: subscribed!, tmdbId: movie.tmdbId, paths });
      return visible;
    };
    const ctx: WorkerHost = {
      db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services,
      onPlexChange(section:string) {
        expect(subscribed).toBeUndefined();
        subscribed = section;
        return () => { subscribed = undefined; };
      },
    };
    const tick = operationDispatcher(ctx);
    async function park(movie: typeof fixtureMovie, section: string) {
      settings.movies.plexSectionId = section;
      repo.settings.updateSettings(settings);
      fixture.clearOffers();
      const offer = fixture.addOffer("movie-" + movie.tmdbId, 1920);
      const { targetId } = repo.movies.request(user.id, movie, settings.movies.qualityPolicy);
      const acquisition = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
      const id = repo.jobs.getJobExecution(acquisition.job_id!)!.run_id;
      await tickJob(ctx,acquisition.job_id!,{leaseMs:30_000});
      expect(repo.operations.get(id)?.stage).toBe("observe-transfer");
      expect(repo.operations.signalTransfers("torrent:" + offer.infoHash)).toBe(1);
      const before = Date.now();
      expect(await tick()).toBe(true);
      const waiting = repo.operations.get(id)!;
      expect(waiting).toMatchObject({ stage: "verify-publication", status: "waiting", lease: null });
      expect(waiting.due_ms).toBeGreaterThanOrEqual(before + 60_000);
      expect(waiting.due_ms).toBeLessThanOrEqual(Date.now() + 60_000);
      expect(subscribed).toBeUndefined();
      expect(checks.at(-1)).toMatchObject({ section, tmdbId: movie.tmdbId });
      expect(checks.at(-1)!.paths).toHaveLength(1);
      expect(repo.movies.target(targetId)?.active_version_id).toBeNull();
      expect(repo.movies.publicationAcquisitionId(targetId)).toBe(acquisition.id);
      const version = repo.movies.importedVersion(acquisition.id);
      expect(version).not.toBeNull();
      expect(await tick()).toBe(false);
      return { id, targetId, waiting, version };
    }
    const first = await park(fixtureMovie, "7");
    const second = await park({ ...fixtureMovie, tmdbId: 102, title: "A Related Film" }, "8");
    expect(checks).toHaveLength(2);
    expect(checks[1]!.paths).not.toEqual(checks[0]!.paths);
    expect(repo.operations.signalPublications("plex:9")).toBe(0);
    expect(repo.operations.get(first.id)).toEqual(first.waiting);
    expect(repo.operations.signalPublications("plex:7")).toBe(1);
    expect(repo.operations.get(second.id)).toEqual(second.waiting);

    settings.movies.plexSectionId = "7";
    repo.settings.updateSettings(settings);
    visible = true;
    expect(await tick()).toBe(true);
    expect(subscribed).toBeUndefined();
    expect(checks).toHaveLength(3);
    expect(checks[2]).toEqual(checks[0]);
    expect(repo.operations.get(first.id)?.status).toBe("done");
    expect(repo.movies.target(first.targetId)?.active_version_id).toBe(first.version);
    expect(repo.operations.get(second.id)).toEqual(second.waiting);
    expect(repo.movies.target(second.targetId)?.active_version_id).toBeNull();
    expect(fixture.stats).toMatchObject({ searches: 2, snatches: 2, probes: 2, scans: 2 });
    settings.movies.plexSectionId = "8";
    repo.settings.updateSettings(settings);
    const file = repo.movies.version(second.version!)!.files[0]!;
    const canonical = path.join(root,"objects",file.relativePath);
    await fs.rename(canonical,canonical + ".old");
    await fs.writeFile(canonical,Buffer.alloc(file.sizeBytes));
    expect(repo.operations.signalPublications("plex:8")).toBe(1);
    await expect(tick()).rejects.toThrow("Publication changed since staging");
    expect(repo.movies.target(second.targetId)?.active_version_id).toBeNull();
    expect(checks).toHaveLength(3);
  } finally { await fs.rm(root, { recursive: true, force: true }); }
});

test("explicit movie retry renews the Plex verification budget after errors past the deadline", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-plex-retry-")));
  try {
    using db = openDatabase(path.join(root, "app.sqlite"));
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view", plexSectionId: "7" };
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "plex-retry", username: "test" });
    const { targetId } = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
    const acquisition = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
    const jobId = acquisition.job_id!;
    const id = repo.jobs.getJobExecution(jobId)!.run_id;
    const fixture = createFixtureMovieServices(root);
    const offer = fixture.addOffer("plex-retry", 1920);
    fixture.services.timing = { ...fixture.services.timing, plexAttempts: 2, plexRetryMs: 60_000 };
    fixture.setPlexVerified(false);
    const tick = operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services });
    expect(await tick()).toBe(true);
    expect(repo.operations.signalTransfers("torrent:" + offer.infoHash)).toBe(1);
    expect(await tick()).toBe(true);
    const pending = repo.operations.get(id)!;
    expect(pending).toMatchObject({ stage: "verify-publication", status: "waiting", lease: null });
    const { identity, window, seal } = JSON.parse(pending.state_json!);
    expect(seal).toMatch(/^[a-f0-9]{64}$/);
    const versionId = repo.movies.importedVersion(acquisition.id);
    expect(versionId).not.toBeNull();
    expect(identity).toMatchObject({ acquisitionId: acquisition.id, versionId, items: [targetId] });
    expect(fixture.stats.scans).toBe(1);
    fixture.services.client.ensureAdded = async () => { throw new Error("Unexpected second torrent add"); };

    const { library } = fixture.services;
    const verify = library.verify;
    library.verify = async () => { throw new Error("Plex offline"); };
    const attempts = repo.jobs.getJob(jobId)!.max_attempts;
    for (let i = 0; i < attempts; i++) {
      setSystemTime(new Date(repo.operations.get(id)!.due_ms + 1));
      expect(Date.now()).toBeGreaterThan(window.deadline);
      await expect(tick()).rejects.toThrow("Plex offline");
    }
    expect(repo.jobs.getJobStatus(jobId)).toBe("failed");
    expect(repo.movies.target(targetId)?.active_version_id).toBeNull();
    const failed = JSON.parse(repo.operations.get(id)!.state_json!);
    expect(failed.window.deadline).toBe(window.deadline);
    expect(failed.window.scanAt).toBeGreaterThan(Date.now());
    const scans = fixture.stats.scans;
    library.verify = verify;
    expect(repo.jobs.retryJob(jobId).status).toBe("queued");
    expect(JSON.parse(repo.operations.get(id)!.state_json!)).toMatchObject({v:2,identity,seal,window:null});
    expect(await tick()).toBe(true);
    const retried = repo.operations.get(id)!;
    expect(retried).toMatchObject({ stage: "verify-publication", status: "waiting", lease: null });
    expect(JSON.parse(retried.state_json!)).toMatchObject({v:2,identity,seal});
    expect(retried.due_ms).toBeGreaterThan(Date.now());
    expect(fixture.stats.scans).toBe(scans + 1);
    expect(repo.movies.publicationAcquisitionId(targetId)).toBe(acquisition.id);
    fixture.setPlexVerified(true);
    expect(repo.operations.signalPublications("plex:7")).toBe(1);
    expect(await tick()).toBe(true);
    expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(repo.movies.target(targetId)?.active_version_id).toBe(versionId);
    expect(fixture.stats).toMatchObject({ searches: 1, snatches: 1, probes: 1, scans: scans + 1 });
  } finally {
    setSystemTime();
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("an indexer wait frees its slot; cancellation fences the old claim and retry stays in SQLite", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-defer-")));
  try {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/view" };
    repo.settings.updateSettings(settings);
    const ctx = { db: repo.db, getSettings: () => repo.settings.ensureSettings() };
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "defer", username: "test", isAdmin: false });
    const target = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy).targetId;
    const jobId = queueMovieAcquisition(forMovieAdmission(repo), target, "initial").acquisition.job_id!;
    const limits = { leaseMs: 30_000 };
    const claim = () => createAdmission(repo.db,new Set(),limits.leaseMs)();
    const first = repo.jobs.getJobExecution(jobId)!.run_id;
    using invoked = spyOn(workerInvoker,"invoke");
    const services = createFixtureMovieServices(root).services;
    const retryAt = new Date(Date.now() + 180_000).toISOString();
    await tickJob({...ctx,movieServices:{ ...services, search: async () => ({
      offers: [], warnings: [], deferred: [{ provider: "fixture", retryAt }],
    }) }},jobId,limits);
    expect(repo.operations.get(first)).toMatchObject({ status: "waiting", stage: "wait-provider", lease: null });
    expect(repo.operations.signalTransfers()).toBe(0);
    expect(claim()).toBeNull();
    expect(repo.jobs.markJobCancelled(jobId).status).toBe("cancelled");
    expect(repo.jobs.retryJob(jobId).status).toBe("queued");
    const next = repo.jobs.getJobExecution(jobId)!.run_id;
    expect(next).not.toBe(first);
    const grant = invoked.mock.calls[0]![2];
    const prior = "task" in grant && grant.task;
    if (!prior || typeof prior !== "object" ||
        !("assertOperationActive" in prior) || typeof prior.assertOperationActive !== "function")
      throw Error("Missing acquisition guard");
    expect(prior.assertOperationActive).toThrow("exclusive ownership");
    db.exec("UPDATE jobs SET max_attempts=1");
    await expect(tickJob({...ctx,movieServices:{ ...services, search: async () => {
      throw new Error("offline");
    } }},jobId,limits)).rejects.toThrow("offline");
    expect(repo.jobs.getJobStatus(jobId)).toBe("failed");
    expect(repo.jobs.retryJob(jobId).status).toBe("queued");
    const retry = claim();
    expect(retry?.claim.id).toBe(next);
    retry?.release();
    expect(repo.jobs.listExecutionJobs().every(job => repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
  } finally { await fs.rm(root, { recursive: true, force: true }); }
});
