import { expect, spyOn, test } from "bun:test";
import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { Database } from "bun:sqlite";
import bencode from "bencode";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { upgradeInstallation } from "../../src/db/lifecycle/upgrade";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { BooksRepo } from "../../src/repo";
import { LostLease } from "../../src/runtime/lease";
import { defaultSettings } from "../../src/settings";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { acquireMovie } from "../../src/movies/acquisition";
import { movieRoots, prepareMovie } from "../../src/movies/acquisition-input";
import { movieViewEntries } from "../../src/movies/publication";
import { movieRequestView, queueMovieAcquisition } from "../../src/movies/service";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { testWorker } from "../fixtures/native-worker";
import { crossSeedOffer, queueSelectedCrossSeeds } from "../../src/media/cross-seed";
import { rememberSelectedCopies, selectedCopies } from "../../src/media/selected-copies";
import { MetainfoHttpError } from "../../src/media/metainfo-client";
import { readCanonicalDownload } from "../../src/media/canonical-download";
import { queueMovieEviction, type RetentionAdapters } from "../../src/media/retention-policy";
import { TorrentRecordsRepo } from "../../src/media/torrent-records";
import {
  createFixtureMovieServices,
  fixtureMovie,
} from "../fixtures/movie-services";

async function setup(requestedPolicy = policy, store: "legacy" | "converted" | "fresh" = "legacy") {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-acquire-")),
  );
  const file = path.join(root, "app.sqlite");
  const db = store === "fresh" ? openDatabase(file) : new Database(file);
  if (store !== "fresh") runMigrations(db);
  const repo = new BooksRepo(db);
  const settings = defaultSettings();
  settings.movies = {
    ...settings.movies,
    managedRoot: root,
    plexViewPath: "/data/views/plex/movies",
  };
  repo.updateSettings(settings);
  const user = repo.identity.upsertUser({
    provider: "local",
    providerUserId: "movie",
    username: "requester",
    isAdmin: false,
  });
  const request = repo.movies.request(user.id, fixtureMovie, requestedPolicy);
  if (store === "converted") convertApplication(db);
  const fixture = createFixtureMovieServices(root);
  const context = {
    repo,
    getSettings: () => repo.getSettings(),
    onLog: () => {},
    movieServices: fixture.services,
  };
  const enqueue = (reason: "initial" | "upgrade" = "initial", maxAttempts = 1) =>
    repo.movies.startAcquisition(
      request.targetId,
      reason,
      (id) =>
        repo.createJob({
          type: "movie_acquire",
          payload: { acquisitionId: id },
          maxAttempts,
        }).id,
    ).acquisition;
  return {
    root,
    db,
    repo,
    fixture,
    user,
    request,
    context,
    enqueue,
    close: async () => {
      db.close();
      await fs.rm(root, { recursive: true, force: true });
    },
  };
}
test("the movie configuration pins the client that will actually register the transfer", async () => {
  const s = await setup();
  try {
    const job = s.repo.getJob(s.enqueue().job_id!)!;
    const selected = s.fixture.services;
    const other = {...selected,client:{...selected.client,id:"different-client"}};
    const original = await prepareMovie(s.context,job,selected);
    const resolved = await prepareMovie({...s.context,movieServices:other},job,selected);
    const changed = await prepareMovie(s.context,job,other);
    expect(original?.configuration).toBeDefined();
    expect(resolved?.configuration).toBe(original!.configuration);
    expect(changed?.configuration).not.toBe(original!.configuration);
  } finally { await s.close(); }
});

test("new movie downloads write straight into canonical objects and publish the same inode", async () => {
  const s = await setup();
  try {
    s.fixture.services.client.capabilities.canonicalDownloads = true;
    let sealed = 0;
    s.fixture.services.client.sealDownload = async () => { sealed++; };
    s.fixture.addOffer("canonical-first", 1280);
    const acquisition = s.enqueue();
    await acquireMovie(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services);
    const [download] = s.repo.movies.downloads(s.request.targetId);
    const location = JSON.parse(download!.location_json);
    const sourceRoot = path.join(s.root, "downloads", location.relativePath);
    const plan = (await readCanonicalDownload(path.join(s.root, "objects"), sourceRoot))!;
    expect(plan.sealed).toBe(true); expect(sealed).toBe(1);
    const version = s.repo.movies.version(s.repo.movies.target(s.request.targetId)!.active_version_id!)!;
    expect(version.files[0]!.id).toBe(plan.files[0]!.id);
    const view = path.join(sourceRoot, plan.files[0]!.path), canonical = path.join(s.root, "objects", version.files[0]!.relativePath);
    expect((await fs.lstat(view)).isSymbolicLink()).toBe(true);
    expect(await fs.realpath(view)).toBe(canonical);
    expect((await fs.stat(view)).ino).toBe((await fs.stat(canonical)).ino);
    expect((await fs.stat(canonical)).nlink).toBe(1);
    expect(s.fixture.stats.snatches).toBe(1);
  } finally { await s.close(); }
});
test.each(["lost lease", "finish failure"] as const)("movie promotion and acquisition completion commit together: %s", async fault => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const { targetId } = s.request;
    const revision = s.repo.movies.target(targetId)!.revision;
    s.fixture.addOffer("atomic-publication", 1920);
    const acquisition = s.enqueue();
    const job = acquisition.job_id!;
    const run = s.repo.getJobExecution(job)!.run_id;
    const { library } = s.fixture.services;
    const verify = library.verify;
    let verifications = 0;
    library.verify = async (...args) => {
      const verified = await verify(...args);
      if (verified) verifications++;
      return verified;
    };
    if (fault === "finish failure") {
      s.db.run(`CREATE TEMP TRIGGER fail_movie_finish BEFORE UPDATE OF status ON lifecycle_acquisitions
        WHEN OLD.id='movie:${acquisition.id}' AND NEW.status='finished'
        BEGIN SELECT RAISE(ABORT, 'Movie finish failed'); END`);
    }
    const tick = operationDispatcher({
      ...s.context,
      onPlexChange: () => () => {
        if (fault === "lost lease") throw new LostLease("Interrupted after movie publication");
      },
    });
    async function publish() {
      for (let i = 0; i < 10; i++) {
        s.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
        expect(await tick()).toBe(true);
      }
    }
    await expect(publish()).rejects.toThrow(fault === "lost lease" ? "Interrupted after movie publication" : "Movie finish failed");
    expect(verifications).toBe(1);
    const version = s.repo.movies.importedVersion(acquisition.id);
    expect(version).not.toBeNull();
    using db = new Database(path.join(s.root, "app.sqlite"));
    const repo = new BooksRepo(db);
    const publication = () => ({
      selected: repo.movies.target(targetId)!.active_version_id,
      revision: repo.movies.target(targetId)!.revision,
      finished: !!repo.movies.acquisition(acquisition.id)!.finished_at,
      available: repo.movies.events(targetId).filter(event => event.stage === "available").length,
    });
    if (fault === "finish failure") {
      expect(publication()).toEqual({ selected: null, revision, finished: false, available: 0 });
      return;
    }

    const beforeRestart = publication();
    expect(repo.operations.get(run)?.status).toBe("running");
    const effects = { ...s.fixture.stats, verifications };
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
    const resume = operationDispatcher({ ...s.context, repo, getSettings: () => repo.getSettings() });
    expect(await resume()).toBe(true);
    expect(repo.getJobStatus(job)).toBe("succeeded");
    const committed = { selected: version, revision: revision + 1, finished: true, available: 1 };
    expect({ beforeRestart, afterRestart: publication(), effects: { ...s.fixture.stats, verifications } })
      .toEqual({ beforeRestart: committed, afterRestart: committed, effects });
  } finally { await s.close(); }
});

for (const store of ["converted", "fresh"] as const) {
  test.each(["staged publication", "unresolved registration"] as const)(
    `a movie request rejoins the failed writer after %s (${store})`, async fault => {
      const s = await setup(policy, store);
      try {
        const { repo, fixture, request: { targetId } } = s;
        const viewer = repo.identity.upsertUser({ provider: "local", providerUserId: "second", username: "second" });
        const returning = fault === "staged publication";
        // Leave a live claimant when the first viewer withdraws so the writer stays open.
        if (returning) repo.movies.request(viewer.id, fixtureMovie, policy);
        const offer = fixture.addOffer("only-movie", 1280);
        // Use a managed client identity so a lost reply also holds durable add admission.
        const clientId = "transmission:11111111-1111-4111-8111-111111111111";
        const daemon = fixture.services.client;
        fixture.services.client = { ...daemon, id: clientId,
          ensureAdded: async input => ({ ...await daemon.ensureAdded(input), clientId }) };
        const registration = () => repo.registrations.state({ clientId, infoHash: offer.infoHash! });
        const { client, library } = fixture.services;
        const add = client.ensureAdded, verify = library.verify;
        const failure = new Error(fault);
        if (returning) library.verify = async () => { throw failure; };
        else client.ensureAdded = async input => {
          await add(input);
          throw failure; // The daemon accepted the add but the reply never reached the writer.
        };
        const original = queueMovieAcquisition(repo, targetId, "initial").acquisition;
        const job = original.job_id!;
        // A second automatic attempt would reconcile the landed add before the viewer returns.
        if (fault === "unresolved registration") s.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [job]);
        const run = repo.getJobExecution(job)!.run_id;
        const tick = operationDispatcher(s.context);
        for (let step = 0; step < 12 && repo.getJobStatus(job) !== "failed"; step++) {
          s.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
          try { expect(await tick()).toBe(true); }
          catch (error) { if (error !== failure) throw error; }
        }
        expect(repo.getJobStatus(job)).toBe("failed");
        expect(repo.movies.acquisition(original.id)!.finished_at).toBeNull();
        expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
        expect(fixture.stats.snatches).toBe(1);
        const staged = repo.movies.importedVersion(original.id);
        if (returning) {
          expect(staged).not.toBeNull();
          expect(repo.movies.publicationAcquisitionId(targetId)).toBe(original.id);
          withdrawMediaRequest(repo, "movies", s.request.requestId);
          expect(repo.movies.requestById(s.request.requestId)!.withdrawn_at).not.toBeNull();
        } else {
          expect(registration().users).toHaveLength(1);
          expect(repo.movies.downloads(targetId)).toHaveLength(0);
          expect(JSON.parse(repo.movies.acquisition(original.id)!.decision_json!).adding).toMatchObject({
            jobId: job, acquisitionId: original.id, cache: { infoHash: offer.infoHash },
          });
        }
        client.ensureAdded = async () => { throw new Error("Must not repeat the original add"); };
        library.verify = verify;
        expect(repo.movies.currentAcquisition(targetId)?.id).toBe(original.id);
        expect(repo.getJobStatus(job)).toBe("failed");
        const { request, joined } = repo.transaction(() => {
          const next = repo.movies.request(returning ? s.user.id : viewer.id, fixtureMovie, policy);
          expect(next.targetId).toBe(targetId);
          expect(movieRequestView(repo, next.requestId).available).toBe(false);
          return { request: next, joined: queueMovieAcquisition(repo, next.targetId, "initial") };
        });
        expect(joined.acquisition).toMatchObject({ id: original.id, job_id: job });
        expect(joined.shared).toBe(true);
        expect(repo.getJobExecution(job)!.run_id).toBe(run);
        expect(repo.getJobStatus(job)).toBe("queued");
        for (let step = 0; step < 8 && repo.getJobStatus(job) !== "succeeded"; step++) {
          repo.operations.signalTransfers();
          expect(await tick()).toBe(true);
        }
        expect(repo.getJobStatus(job)).toBe("succeeded");
        expect(repo.listJobsByType("movie_acquire").map(row => row.id)).toEqual([job]);
        expect(repo.movies.acquisitions(targetId).map(row => row.id)).toEqual([original.id]);
        expect(repo.movies.acquisition(original.id)!.finished_at).not.toBeNull();
        expect(movieRequestView(repo, request.requestId).available).toBe(true);
        expect(repo.movies.target(targetId)!.active_version_id).toBe(staged ?? repo.movies.importedVersion(original.id));
        expect(repo.movies.publications()).toHaveLength(0);
        expect(repo.movies.events(targetId).filter(event => event.stage === "available")).toHaveLength(1);
        expect(repo.movies.downloads(targetId, original.id).map(row => row.native_id)).toEqual([offer.infoHash!]);
        expect(fixture.stats).toMatchObject({ snatches: 1, searches: 1, removals: 0 });
        const roots = movieRoots(s.root, repo.getSettings().movies.plexViewPath);
        const entries = movieViewEntries(repo.movies, roots);
        expect(entries).toHaveLength(1);
        const [entry] = entries;
        expect(await fs.realpath(path.join(roots.viewRoot, entry!.relativePath))).toBe(entry!.contentPath);
        const links = await fs.readdir(roots.viewRoot, { recursive: true });
        expect(links.filter(name => name.endsWith(".mkv"))).toEqual([entry!.relativePath]);
        const files = await fs.readdir(roots.contentRoot, { recursive: true });
        expect(files.filter(name => name.endsWith(".mkv"))).toEqual([path.relative(roots.contentRoot, entry!.contentPath)]);
        expect(registration().users).toHaveLength(0);
      } finally { await s.close(); }
    });
}

for (const migration of ["shared","convert during restart"] as const)
test(`lost acknowledgement of a reused movie repairs the missing target view without republishing (${migration})`, async () => {
  const s = await setup();
  try {
    if (migration === "shared") convertApplication(s.db);
    const roots = movieRoots(s.root, s.repo.getSettings().movies.plexViewPath);
    const offer = s.fixture.addOffer("original", 1280);
    const original = s.enqueue();
    const tick = operationDispatcher(s.context);
    expect(await tick()).toBe(true);
    expect(await tick()).toBe(true);
    expect(s.repo.operations.signalTransfers("torrent:" + offer.infoHash)).toBe(1);
    expect(await tick()).toBe(true);
    expect(s.repo.getJobStatus(original.job_id!)).toBe("succeeded");
    const version = s.repo.movies.importedVersion(original.id);
    expect(version).not.toBeNull();
    const [source] = movieViewEntries(s.repo.movies, roots);

    const user = s.repo.identity.upsertUser({ provider: "local", providerUserId: "reuse", username: "reuse" });
    const { targetId } = s.repo.movies.request(user.id, fixtureMovie, {
      ...policy, minimumPreferenceGain: policy.minimumPreferenceGain + 1,
    });
    expect(targetId).not.toBe(s.request.targetId);
    const reuse = queueMovieAcquisition(s.repo, targetId, "initial").acquisition;
    const run = s.repo.getJobExecution(reuse.job_id!)!.run_id;
    const publish = operationDispatcher({
      ...s.context,
      onPlexChange: () => () => { throw new LostLease("Lost reuse acknowledgement"); },
    });
    await expect(publish()).rejects.toThrow("Lost reuse acknowledgement");

    using db = new Database(path.join(s.root, "app.sqlite"));
    if (migration !== "shared") convertApplication(db);
    const repo = new BooksRepo(db);
    expect(repo.operations.get(run)?.status).toBe("running");
    expect(repo.movies.acquisition(reuse.id)?.finished_at).toBeTruthy();
    expect(repo.movies.importedVersion(reuse.id)).toBeNull();
    const selected = repo.movies.target(targetId)!;
    expect(selected.active_version_id).toBe(version);
    expect(repo.movies.publishedItems(original).map(row => row.itemId))
      .toEqual(migration === "shared" ? ["movie:" + s.request.targetId] : []);
    expect(repo.movies.publishedItems(reuse)).toEqual([{itemId:"movie:" + targetId,versionId:version!,episodeId:null}]);
    expect(repo.movies.publishedItems({...original,target_id:targetId})).toEqual([]);
    db.run("UPDATE movie_attempt_keys SET decision_json='{}' WHERE id=?", [reuse.id]);
    const reused = movieViewEntries(repo.movies, roots).find(entry => entry.relativePath !== source!.relativePath)!;
    const link = path.join(roots.viewRoot, reused.relativePath);
    expect(await fs.realpath(link)).toBe(source!.contentPath);
    await fs.unlink(link);
    const otherLink = path.join(roots.viewRoot,source!.relativePath);
    await fs.unlink(otherLink);

    const effects = { ...s.fixture.stats };
    s.fixture.services.library.verify = async () => { throw new Error("Unexpected Plex verification"); };
    s.fixture.services.client.ensureAdded = async () => { throw new Error("Unexpected torrent add"); };
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
    const resume = operationDispatcher({ ...s.context, repo, getSettings: () => repo.getSettings() });
    expect(await resume()).toBe(true);
    expect(repo.getJobStatus(reuse.job_id!)).toBe("succeeded");
    expect(s.fixture.stats).toEqual(effects);
    expect(repo.movies.target(targetId)?.revision).toBe(selected.revision);
    expect(repo.movies.events(targetId).filter(event => event.stage === "available")).toHaveLength(1);
    expect(await fs.realpath(link)).toBe(source!.contentPath);
    await expect(fs.lstat(otherLink)).rejects.toMatchObject({code:"ENOENT"});
  } finally { await s.close(); }
});

test("a malformed reuse decision cannot claim an existing manual selection during conversion", async () => {
  const s = await setup();
  try {
    s.fixture.addOffer("original",1280);
    const original = s.enqueue();
    await acquireMovie(s.context,s.repo.getJob(original.job_id!)!,s.fixture.services);
    const version = s.repo.movies.importedVersion(original.id)!;
    expect(version).toBe(1);
    const {targetId} = s.repo.movies.request(s.user.id,fixtureMovie,{
      ...policy, minimumPreferenceGain:policy.minimumPreferenceGain + 1,
    });
    const other = queueMovieAcquisition(s.repo,targetId,"initial").acquisition;
    s.repo.movies.selectVersion(targetId,version,0);
    s.repo.movies.decision(other.id,{reusedVersionId:true});
    s.repo.movies.finishAcquisition(other.id);
    convertApplication(s.db);
    expect(s.repo.movies.target(targetId)?.active_version_id).toBe(version);
    expect(s.repo.movies.publishedItems(other)).toEqual([]);
  } finally { await s.close(); }
});

for (const migration of ["shared","upgrade after failure","convert after failure"] as const)
test(`movie upgrade retry retires the old Plex link after post-selection cleanup fails (${migration})`, async () => {
  const s = await setup();
  try {
    if (migration !== "convert after failure") convertApplication(s.db);
    const { targetId } = s.request;
    const roots = movieRoots(s.root, s.repo.getSettings().movies.plexViewPath);
    const tick = operationDispatcher(s.context);
    async function drive(job: number) {
      const run = s.repo.getJobExecution(job)!.run_id;
      for (let i = 0; i < 10 && s.repo.getJobStatus(job) !== "succeeded"; i++) {
        s.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
        expect(await tick()).toBe(true);
      }
      expect(s.repo.getJobStatus(job)).toBe("succeeded");
    }
    s.fixture.addOffer("original", 1280);
    await drive(s.enqueue().job_id!);
    const oldLink = path.join(roots.viewRoot, movieViewEntries(s.repo.movies, roots)[0]!.relativePath);
    const savedLink = path.join(s.root, "saved-link");
    s.fixture.addOffer("upgrade", 1920);
    const upgrade = s.enqueue("upgrade", migration === "shared" ? 2 : 1);
    const { library } = s.fixture.services;
    const verify = library.verify;
    library.verify = async (...args) => {
      const verified = await verify(...args);
      // Only retirement should encounter the foreign file, not initial staging.
      await fs.rename(oldLink, savedLink);
      await fs.writeFile(oldLink, "foreign");
      return verified;
    };
    await expect(drive(upgrade.job_id!)).rejects.toThrow("Refusing to replace a regular file");
    const selected = s.repo.movies.target(targetId)!;
    expect(selected.active_version_id).toBe(s.repo.movies.importedVersion(upgrade.id));
    expect(selected.active_version_id).not.toBeNull();
    await fs.rename(savedLink, oldLink);
    library.verify = verify;

    using db = new Database(path.join(s.root, "app.sqlite"));
    if (migration === "convert after failure") convertApplication(db);
    if (migration === "upgrade after failure") {
      db.exec("ALTER TABLE lifecycle_publications DROP COLUMN publisher_id; UPDATE lifecycle_installation SET revision=29");
      upgradeInstallation(db);
    }
    const repo = new BooksRepo(db);
    if (migration !== "shared") {
      expect(repo.getJobStatus(upgrade.job_id!)).toBe("failed");
      repo.retryJob(upgrade.job_id!);
    }
    expect(repo.movies.publishedItems(upgrade).map(row => row.itemId)).toEqual(["movie:" + targetId]);
    const run = repo.getJobExecution(upgrade.job_id!)!.run_id;
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
    const resume = operationDispatcher({ ...s.context, repo, getSettings: () => repo.getSettings() });
    expect(await resume()).toBe(true);
    expect(repo.getJobStatus(upgrade.job_id!)).toBe("succeeded");
    expect(repo.movies.target(targetId)!.revision).toBe(selected.revision);
    expect(s.fixture.stats.snatches).toBe(2);
    await expect(fs.lstat(oldLink)).rejects.toMatchObject({ code: "ENOENT" });
    const [current] = movieViewEntries(repo.movies, roots);
    expect(await fs.realpath(path.join(roots.viewRoot, current!.relativePath))).toBe(current!.contentPath);
  } finally { await s.close(); }
});

test("movie completion queues selected tracker copies before Plex, without duplicate dispatch", async () => {
  const s = await setup();
  try {
    const primary = s.fixture.addOffer("primary", 1280);
    const copy = { ...primary, key: "other-tracker", provider: "Other", url: "https://other.invalid/private" };
    const select = s.fixture.services.decider.select;
    s.fixture.services.search = async () => ({ offers: [primary, copy], warnings: [] });
    s.fixture.services.decider.select = async input => ({ ...await select(input), matchingOffers: [copy] });
    s.fixture.setPlexVerified(false);
    const acquisition = s.enqueue();
    const job = s.repo.getJob(acquisition.job_id!)!;
    await expect(acquireMovie(s.context, job, s.fixture.services)).rejects.toThrow("Plex did not verify");
    const [receipt] = s.repo.crossSeed.receipts();
    expect(receipt).toBeDefined();
    expect(receipt!.command.selectionCopyId).toBeDefined();
    expect(receipt!.command.releaseId).toBeUndefined();
    expect(crossSeedOffer(s.repo, receipt!.command).key).toBe(copy.key);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.repo.movies.target(s.request.targetId)!.active_version_id).toBeNull();
    expect(queueSelectedCrossSeeds(s.repo, { media: "movie", targetId: s.request.targetId }, acquisition.id, primary.key)[0]?.jobId).toBe(receipt!.jobId);
    expect(s.repo.crossSeed.receipts()).toHaveLength(1);
    expect(s.fixture.stats.snatches).toBe(1);
  } finally { await s.close(); }
});
test("a completed download that fails import review never dispatches its selected copies", async () => {
  const s = await setup();
  try {
    const primary = s.fixture.addOffer("primary", 1280);
    const copy = { ...primary, key: "other", provider: "Other" };
    const select = s.fixture.services.decider.select;
    s.fixture.services.search = async () => ({ offers: [primary, copy], warnings: [] });
    s.fixture.services.decider.select = async input => ({ ...await select(input), matchingOffers: [copy] });
    s.fixture.services.decider.inspect = async () => { throw new Error("Synthetic import review failure"); };
    const acquisition = s.enqueue();
    await expect(acquireMovie(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services)).rejects.toThrow("import review failure");
    expect(selectedCopies(s.repo, { media: "movie", targetId: s.request.targetId }, acquisition.id, primary.key)).toHaveLength(1);
    expect(s.repo.crossSeed.receipts()).toHaveLength(0);
    expect(s.fixture.stats.snatches).toBe(1);
  } finally { await s.close(); }
});
test("movie acquisition publishes, upgrades without losing old bytes, and retains equal-quality versions", async () => {
  const s = await setup();
  try {
    s.fixture.addOffer("first", 1280);
    await acquireMovie(
      s.context,
      s.repo.getJob(s.enqueue().job_id!)!,
      s.fixture.services,
    );
    const first = s.repo.movies.target(s.request.targetId)!.active_version_id!;
    expect(first).toBeGreaterThan(0);
    expect(s.repo.movies.events(s.request.targetId).at(-1)?.stage).toBe(
      "available",
    );
    s.fixture.addOffer("better", 1920);
    await acquireMovie(
      s.context,
      s.repo.getJob(s.enqueue("upgrade").job_id!)!,
      s.fixture.services,
    );
    expect(
      s.repo.movies.target(s.request.targetId)!.active_version_id,
    ).not.toBe(first);
    const old = s.repo.movies.version(first)!.files[0]!;
    expect(
      await fs.readFile(path.join(s.root, "objects", old.relativePath), "utf8"),
    ).toContain("first");
    const selected = s.repo.movies.target(
      s.request.targetId,
    )!.active_version_id;
    s.fixture.addOffer("equal", 1920);
    await acquireMovie(
      s.context,
      s.repo.getJob(s.enqueue("upgrade").job_id!)!,
      s.fixture.services,
    );
    expect(s.repo.movies.target(s.request.targetId)!.active_version_id).toBe(
      selected,
    );
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.fixture.stats.removals).toBe(0);
  } finally {
    await s.close();
  }
});

for (const issue of ["missing", "duplicated"] as const) {
  test(`movie inspection refuses a ${issue} file index before probing or publishing`, async () => {
    const s = await setup();
    try {
      const { client } = s.fixture.services;
      s.fixture.addOffer("invalid-manifest", 1280);
      const files = client.files.bind(client);
      client.files = async ref => {
        const members = await files(ref);
        return issue === "missing" ? [] : [...members, members[0]!];
      };
      let probes = 0;
      s.fixture.services.probe = async () => { probes++; throw new Error("Unexpected probe"); };
      const acquisition = s.enqueue();
      await expect(acquireMovie(s.context, s.repo.getJob(acquisition.job_id!)!, s.fixture.services))
        .rejects.toThrow("manifest changed");
      expect(probes).toBe(0);
      expect(s.repo.movies.publications()).toHaveLength(0);
    } finally { await s.close(); }
  });
}
for (const same of [true,false]) test(`a saved movie link can only refresh from the same listing (same: ${same})`, async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const { services, addOffer } = s.fixture;
    const offer = addOffer("chosen", 1920);
    const acquisition = s.enqueue();
    const fetch = services.fetchMetainfo;
    services.fetchMetainfo = async () => { throw new Error("Interrupted before fetch"); };
    await expect(operationDispatcher(s.context)()).rejects.toThrow("Interrupted before fetch");
    const fresh = {...offer, url:offer.url + "?fresh", infoHash:same ? offer.infoHash : "f".repeat(40)};
    services.search = async () => ({offers:[fresh], warnings:[]});
    services.decider.select = async () => { throw new Error("Unexpected second review"); };
    const requests: string[] = [];
    services.fetchMetainfo = async current => {
      requests.push(current.url);
      if (current.url === offer.url) throw new MetainfoHttpError(410, 0);
      return fetch(current);
    };
    s.repo.retryJob(acquisition.job_id!);
    const tick = operationDispatcher(s.context);
    if (same) expect(await tick()).toBe(true);
    else await expect(tick()).rejects.toThrow("HTTP 410");
    expect(requests).toEqual(same ? [offer.url, fresh.url] : [offer.url]);
    expect(s.fixture.stats.snatches).toBe(same ? 1 : 0);
  } finally { await s.close(); }
});

test("a movie cannot select a changed torrent under an existing cross-seed source key", async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const offer = s.fixture.addOffer("changed",1920);
    const acquisition = s.enqueue();
    rememberSelectedCopies(s.repo,{media:"movie",targetId:s.request.targetId},acquisition.id,
      {...offer,infoHash:"a".repeat(40)});
    await expect(operationDispatcher(s.context)()).rejects.toThrow("Selection identity changed");
    expect(s.fixture.stats.snatches).toBe(0);
    expect(s.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-selected'").all()).toEqual([]);
  } finally { await s.close(); }
});

for (const change of ["review", "limit"] as const) {
  test(`a movie restart rechecks the saved ${change} before using a selection`, async () => {
    const s = await setup();
    try {
      convertApplication(s.db);
      const {services, addOffer} = s.fixture;
      const offer = addOffer("chosen", 1920);
      const acquisition = s.enqueue();
      let fetched = 0;
      services.fetchMetainfo = async () => {
        fetched++;
        throw new Error("Interrupted after selection");
      };
      await expect(operationDispatcher(s.context)()).rejects.toThrow("Interrupted after selection");
      expect(s.db.query(`SELECT json_type(value_json,'$.review') IS NULL FROM app_state
        WHERE key GLOB 'release-selection:movie:*'`).values()).toEqual([[1]]);
      if (change === "review") {
        expect(s.db.query(`UPDATE app_state SET value_json=json_set(value_json,'$.attempts[0].review.reason','altered')
          WHERE key GLOB 'acquisition:ranking:*'`).run().changes).toBe(1);
      } else {
        const settings = s.repo.getSettings();
        settings.movies.maximumReleaseBytes = offer.sizeBytes! - 1;
        s.repo.updateSettings(settings);
      }
      services.search = async () => { throw new Error("New search under changed rules"); };
      const repo = new BooksRepo(s.db);
      repo.retryJob(acquisition.job_id!);
      await expect(operationDispatcher({...s.context,repo})()).rejects.toThrow(
        change === "review" ? "Mismatched selection checkpoint" : "New search under changed rules",
      );
      expect(fetched).toBe(1);
    } finally { await s.close(); }
  });
}
test("a movie restart rejects conflicting transfer keys before recording a rejection or substituting", async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const healthy = s.fixture.addOffer("reviewed", 1920);
    const acquisition = s.enqueue();
    const job = acquisition.job_id!;
    expect(await operationDispatcher(s.context)()).toBe(true);
    const decision = JSON.parse(s.repo.movies.acquisition(acquisition.id)!.decision_json!);
    expect(decision.transfer.offer.key).toBe(healthy.key);
    expect(decision.transfer.selection.offerKey).toBe(healthy.key);
    const [bound] = s.repo.movies.downloads(s.request.targetId, acquisition.id);
    expect(healthy.infoHash).toBe(bound!.native_id);
    expect(decision.transfer.downloadId).toBe(bound!.id);
    expect(s.db.query("SELECT count(*) FROM lifecycle_events WHERE event='candidate-selected'").values()).toEqual([[1]]);

    const unrelated = s.fixture.addOffer("unrelated", 1280);
    const other = new TorrentRecordsRepo(s.db).reserve(
      { clientId: s.fixture.services.client.id, nativeId: unrelated.infoHash! },
      { rootId: "movies", relativePath: "unrelated" }, unrelated.key,
    );
    const admin = s.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    s.repo.releaseHealth.recordConfirmedNuke({ reportId: crypto.randomUUID(), sourceTorrentId: other.id, reason: "Bad release" }, admin.id);
    expect(s.repo.releaseHealth.isOfferBlocked(healthy)).toBe(false);
    expect(s.repo.releaseHealth.isOfferBlocked({key:unrelated.key,infoHash:healthy.infoHash})).toBe(true);
    decision.transfer.offer.key = decision.transfer.selection.offerKey = unrelated.key;
    s.repo.movies.decision(acquisition.id, decision);
    s.fixture.addOffer("replacement", 1280);

    using db = new Database(path.join(s.root, "app.sqlite"));
    const repo = new BooksRepo(db);
    const resume = operationDispatcher({ ...s.context, repo, getSettings: () => repo.getSettings() });
    await expect(resume()).rejects.toThrow("Mismatched selection checkpoint");
    expect(repo.candidateHistory(job, "movie:" + acquisition.id).entries).toEqual([]);
    expect(s.fixture.stats.searches).toBe(1);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(repo.movies.downloads(s.request.targetId, acquisition.id).map(row => row.id)).toEqual([bound!.id]);
  } finally { await s.close(); }
});

test("movie restart consumes an absent add rejected for capacity before searching again", async () => {
  const s = await setup(policy, "fresh");
  try {
    const first = s.fixture.addOffer("first", 1920);
    const fallback = s.fixture.addOffer("fallback", 1280);
    const { services } = s.fixture;
    const { client, search } = services;
    const { ensureAdded, inspect } = client;
    const acquisition = s.enqueue(), job = acquisition.job_id!;
    const pin = () => JSON.parse(s.repo.movies.acquisition(acquisition.id)!.decision_json!).adding;
    client.ensureAdded = async () => { throw new Error("Unknown movie add outcome"); };
    await expect(operationDispatcher(s.context)()).rejects.toThrow("Unknown movie add outcome");
    expect(pin().cache.infoHash).toBe(first.infoHash);

    const observed: string[] = [];
    client.inspect = async ref => { observed.push(ref.nativeId); throw new TorrentNotFoundError(); };
    services.search = async () => { throw new Error("Interrupted fallback search"); };
    const disk = await fs.statfs(s.root, { bigint: true });
    const space = spyOn(fs, "statfs").mockResolvedValue({ ...disk, bavail: 0n });
    try {
      s.db.exec(`CREATE TEMP TRIGGER fail_clear BEFORE UPDATE OF decision_json ON movie_attempt_keys
        WHEN OLD.decision_json -> '$.adding' IS NOT NULL AND NEW.decision_json -> '$.adding' IS NULL
        BEGIN SELECT RAISE(ABORT, 'Cannot clear movie pin'); END`);
      s.repo.retryJob(job);
      await expect(operationDispatcher(s.context)()).rejects.toThrow("Cannot clear movie pin");
      expect(pin().cache.infoHash).toBe(first.infoHash);
      expect(s.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
      s.db.exec("DROP TRIGGER fail_clear");
      s.repo.retryJob(job);
      await expect(operationDispatcher(s.context)()).rejects.toThrow("Interrupted fallback search");
    } finally { space.mockRestore(); }
    expect(observed).toEqual([first.infoHash!, first.infoHash!]);
    expect(s.repo.activityReads.decisions([job]).get(job)?.[0]).toMatchObject({reason:"capacity", outcome:"next"});
    expect(pin()).toBeUndefined();
    client.ensureAdded = ensureAdded;
    client.inspect = inspect;
    services.search = search;
    const repo = new BooksRepo(s.db);
    repo.retryJob(job);
    expect(await operationDispatcher({ ...s.context, repo })()).toBe(true);
    expect(repo.movies.downloads(s.request.targetId).map(row => row.offer_key)).toEqual([fallback.key]);
  } finally { await s.close(); }
});

test("a capacity rejection before restart leaves the movie blocked, not waiting for a new release", async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const {services} = s.fixture;
    s.fixture.addOffer("too-large",1920);
    const length = 1024 ** 5;
    services.fetchMetainfo = async () => bencode.encode({info:{name:"large.mkv",length,"piece length":length,pieces:Buffer.alloc(20)}});
    const search = services.search;
    let interrupted = false;
    services.search = async (...args) => {
      if (!interrupted && s.fixture.stats.searches === 1) {
        interrupted = true;
        throw new Error("Interrupted after capacity rejection");
      }
      return search(...args);
    };
    const job = s.enqueue().job_id!;
    await expect(operationDispatcher(s.context)()).rejects.toThrow("Interrupted after capacity rejection");
    const repo = new BooksRepo(s.db);
    repo.retryJob(job);
    expect(await operationDispatcher({...s.context,repo})()).toBe(true);
    expect(repo.getJobStatus(job)).toBe("succeeded");
    const last = repo.movies.events(s.request.targetId).at(-1);
    expect(last?.stage).toBe("blocked");
    expect(last?.message).toContain("disk space");
    expect(s.fixture.stats.snatches).toBe(0);
  } finally { await s.close(); }
});

for (const ranked of [false,true]) test("a rejected movie and its torrent aliases stay rejected across worker restart, ranked: "+ranked, async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const {services,addOffer} = s.fixture;
    const large = addOffer("oversized-movie",1920);
    const alias = addOffer("alias",1920);
    const good = addOffer("ok",1280);
    const settings = s.repo.getSettings();
    settings.movies.maximumReleaseBytes = good.sizeBytes!;
    s.repo.updateSettings(settings);
    large.sizeBytes = null;
    alias.infoHash = large.infoHash!.toUpperCase();
    alias.sizeBytes = null;
    const fetch = services.fetchMetainfo;
    const fetched: string[] = [];
    let interrupted = false;
    services.fetchMetainfo = async offer => {
      fetched.push(offer.key);
      if (offer.key === good.key && !interrupted) {
        interrupted = true;
        throw new Error("Fixture interruption after rejection");
      }
      return fetch(offer.key === alias.key ? large : offer);
    };
    const select = services.decider.select;
    let reviews = 0;
    services.decider.select = async input => {
      reviews++;
      const result = await select({ ...input,offers:input.offers.map(offer =>
        ({...offer,infoHash:offer.infoHash?.toLowerCase() ?? null})) });
      if (!ranked) return result;
      const review = await select({...input,offers:[good]});
      return {...result,alternatives:[{offer:alias,review:result},{offer:good,review}]};
    };
    const acquisition = s.enqueue();
    await expect(operationDispatcher(s.context)()).rejects.toThrow("Fixture interruption");
    expect(reviews).toBe(ranked ? 1 : 2);
    services.search = async () => { throw new Error("Restart repeated search"); };
    services.decider.select = async () => { throw new Error("Restart repeated selection"); };
    const repo = new BooksRepo(s.db);
    repo.retryJob(acquisition.job_id!);
    const tick = operationDispatcher({...s.context,repo});
    for (let i=0; i<10 && repo.getJobStatus(acquisition.job_id!) !== "succeeded"; i++) {
      repo.operations.signalTransfers();
      expect(await tick()).toBe(true);
    }
    expect(repo.getJobStatus(acquisition.job_id!)).toBe("succeeded");
    expect(fetched).toEqual([large.key,good.key,good.key]);
    expect(s.db.query(`SELECT reference ->> '$.position',reference ->> '$.releaseId' FROM lifecycle_events
      WHERE event='candidate-selected' AND reference ->> '$.acquisitionId'=? ORDER BY sequence`).values("movie:"+acquisition.id))
      .toEqual([[0,"offer:"+large.key],[1,"offer:"+good.key]]);
    expect(JSON.stringify(s.db.query("SELECT reference FROM lifecycle_events").values())).not.toContain("fixture.invalid");
    expect(s.db.query(`SELECT reference ->> '$.reason' FROM lifecycle_events
      WHERE event='candidate-rejected' AND reference ->> '$.acquisitionId'=?`).values("movie:"+acquisition.id))
      .toEqual([["oversize"]]);
    expect(repo.releaseHealth.isOfferBlocked(large)).toBe(false);
  } finally { await s.close(); }
});

for (const shared of [false,true]) test("a stalled manual movie selection never authorizes an automatic replacement: "+shared, async () => {
  const s = await setup();
  try {
    if (shared) convertApplication(s.db);
    const manualOffer = s.fixture.addOffer("stalled",1920,true);
    s.fixture.addOffer("working",1280);
    const acquisition = s.enqueue();
    s.repo.movies.decision(acquisition.id,{manualOffer});
    await acquireMovie(s.context,s.repo.getJob(acquisition.job_id!)!,s.fixture.services);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.fixture.stats.removals).toBe(0);
    expect(s.repo.movies.target(s.request.targetId)!.active_version_id).toBeNull();
    expect(s.repo.movies.events(s.request.targetId).at(-1)?.stage).toBe("blocked");
    expect(s.repo.movies.acquisition(acquisition.id)?.finished_at).toBeTruthy();
    if (shared) expect(s.db.query(`SELECT reference ->> '$.action' FROM lifecycle_events
      WHERE event='candidate-rejected'`).values()).toEqual([["stop"]]);
  } finally { await s.close(); }
});

for (const shared of [false,true]) test("a finished manual rejection is terminal before operation acknowledgement: "+shared, async () => {
  const s = await setup();
  try {
    if (shared) convertApplication(s.db);
    const {services,addOffer,stats} = s.fixture;
    const manualOffer = addOffer("manually-selected-large-copy",1920);
    const other = addOffer("small",1280);
    manualOffer.sizeBytes = null;
    const settings = s.repo.getSettings();
    settings.movies.maximumReleaseBytes = other.sizeBytes!;
    s.repo.updateSettings(settings);
    const row = s.enqueue();
    s.repo.movies.decision(row.id,{manualOffer});
    await acquireMovie(s.context,s.repo.getJob(row.job_id!)!,services);
    expect(s.repo.movies.acquisition(row.id)?.finished_at).toBeTruthy();
    expect(stats.snatches).toBe(0);
    const repo = new BooksRepo(s.db);
    services.search = async () => { throw new Error("Unauthorized replacement search"); };
    services.decider.select = async () => { throw new Error("Repeated manual selection"); };
    expect(await operationDispatcher({...s.context,repo})()).toBe(true);
    expect(repo.getJobStatus(row.job_id!)).toBe("succeeded");
    expect(stats.snatches).toBe(0);
  } finally { await s.close(); }
});

test.each([
  { store: "original", rejected: false },
  { store: "converted", rejected: false },
  { store: "converted", rejected: true },
])("a movie re-request after eviction republishes only the imported seed (%o)", async ({ store, rejected }) => {
  const s = await setup();
  try {
    const { repo, fixture, request: { targetId } } = s;
    if (rejected) {
      fixture.addOffer("wrong-movie", 1920);
      const inspect = fixture.services.decider.inspect;
      fixture.services.decider.inspect = async input => {
        const result = await inspect(input);
        return input.offer.key === "wrong-movie" ? { ...result, fileIndex: null, reason: "Different movie" } : result;
      };
    }
    const offer = fixture.addOffer("only-release", 1280);
    const clientId = "transmission:11111111-1111-4111-8111-111111111111";
    const client = fixture.services.client;
    fixture.services.client = { ...client, id: clientId,
      ensureAdded: async input => ({ ...await client.ensureAdded(input), clientId }) };
    const tick = operationDispatcher(s.context);
    const acquire = async () => {
      const { acquisition } = queueMovieAcquisition(repo, targetId, "initial");
      const job = acquisition.job_id!;
      for (let step = 0; step < 8 && repo.getJobStatus(job) !== "succeeded"; step++) {
        repo.operations.signalTransfers();
        expect(await tick()).toBe(true);
      }
      expect(repo.getJobStatus(job)).toBe("succeeded");
      return acquisition.id;
    };
    await acquire();
    const { snatches } = fixture.stats;
    expect(snatches).toBe(rejected ? 2 : 1);
    const original = repo.movies.version(repo.movies.target(targetId)!.active_version_id!)!.files[0]!;
    const canonical = path.join(s.root, "objects", original.relativePath);
    const bytes = await fs.readFile(canonical);
    const source = repo.movies.torrent(clientId, offer.infoHash!)!;
    const [seed] = await client.files({ clientId, nativeId: offer.infoHash! });
    const old = new Date(Date.now() - 90 * 86_400_000).toISOString();
    s.db.run("UPDATE movie_requests SET created_at=? WHERE target_id=?", [old, targetId]);
    s.db.run("UPDATE retention_events SET created_at=? WHERE namespace='movie-target' AND resource_id=?", [old, String(targetId)]);
    if (store === "converted") convertApplication(s.db);
    const retentionAdapters: RetentionAdapters = {
      watchHistory: async () => ({ state: "watched", coverage: "global-all-users", playCount: 1,
        lastViewedAt: old, activePlayback: "none" }),
      reclaimableAllocation: async file => file.allocatedBytes,
      transmission: { clientId, rpc: { call: async () => ({ torrents: [{
        hashString: offer.infoHash, downloadDir: path.dirname(seed!.path), labels: ["Podible Movies"],
        files: [{ name: path.basename(seed!.path), length: bytes.length, bytesCompleted: bytes.length }],
        leftUntilDone: 0, secondsSeeding: 0, error: 0, status: 6,
      }] }) } },
    };
    const key = { namespace: "movie-target", id: String(targetId) };
    const eviction = await queueMovieEviction(repo, { targetId, expectedRevision: repo.retention.get(key)!.revision,
      reason: "Watched movie" }, retentionAdapters);
    await operationDispatcher({ ...s.context, retentionAdapters })();
    expect(repo.getJobStatus(eviction.jobId)).toBe("succeeded");
    expect(repo.movies.target(targetId)!.active_version_id).toBeNull();
    await expect(fs.stat(canonical)).rejects.toMatchObject({ code: "ENOENT" });
    expect(await fs.readFile(seed!.path)).toEqual(bytes);

    expect(repo.movies.request(s.user.id, fixtureMovie, policy).targetId).toBe(targetId);
    const select = fixture.services.decider.select;
    fixture.services.decider.select = async input => {
      expect(input.offers.map(item => item.key)).toEqual([offer.key]);
      return select(input);
    };
    const retry = await acquire();
    expect(repo.movies.downloads(targetId, retry).map(row => row.id)).toEqual([source.id]);
    const selected = repo.movies.target(targetId)!.active_version_id;
    expect(selected).not.toBeNull();
    const restored = repo.movies.version(selected!)!.files[0]!;
    expect(restored.id).not.toBe(original.id);
    expect(await fs.readFile(path.join(s.root, "objects", restored.relativePath))).toEqual(bytes);
    expect(fixture.stats).toMatchObject({ snatches, rechecks: 0, removals: 0, quiesces: 0 });
  } finally { await s.close(); }
});

test("a new automatic search excludes prior movie transfers even under another listing", async () => {
  const s = await setup();
  try {
    convertApplication(s.db);
    const {services,addOffer,stats} = s.fixture;
    const prior = addOffer("previous-download",1920,true);
    const first = s.enqueue();
    s.repo.movies.decision(first.id,{manualOffer:prior});
    await acquireMovie(s.context,s.repo.getJob(first.job_id!)!,services);
    const good = addOffer("different-download",1280);
    const alias = {...prior,key:"same-transfer",infoHash:prior.infoHash!.toUpperCase()};
    services.search = async () => ({offers:[alias,good],warnings:[]});
    const select = services.decider.select;
    services.decider.select = async input => {
      expect(input.offers.map(o => o.key)).toEqual([good.key]);
      return select(input);
    };
    await acquireMovie(s.context,s.repo.getJob(s.enqueue().job_id!)!,services);
    expect(stats.snatches).toBe(2);
    expect(stats.quiesces).toBe(1);
    expect(s.repo.movies.target(s.request.targetId)!.active_version_id).not.toBeNull();
  } finally { await s.close(); }
});

test("stalled movie downloads are retained and replaced, with visible recovery events", async () => {
  const s = await setup();
  try {
    s.fixture.addOffer("stalled", 1920, true);
    s.fixture.addOffer("working", 1280);
    await acquireMovie(
      s.context,
      s.repo.getJob(s.enqueue().job_id!)!,
      s.fixture.services,
    );
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.fixture.stats.quiesces).toBe(1);
    expect(s.fixture.stats.removals).toBe(0);
    expect(
      s.repo.movies
        .events(s.request.targetId)
        .some((e) => e.stage === "replacing"),
    ).toBe(true);
    expect(
      s.repo.movies.target(s.request.targetId)!.active_version_id,
    ).not.toBeNull();
  } finally {
    await s.close();
  }
});

for (const failure of [
  "unplayable",
  "wrong-movie",
  "wrong-language",
] as const) {
  test(`completed ${failure} release is retained and reacquired from another release`, async () => {
    const s = await setup({ ...policy, audioLanguages: ["en"] });
    try {
      s.fixture.addOffer("bad-content", 1920);
      s.fixture.addOffer("valid-content", 1280);
      const probe = s.fixture.services.probe;
      s.fixture.services.probe = async (file) => {
        if (path.basename(file) === "bad-content.mkv") {
          if (failure === "unplayable") throw new Error("Invalid media");
          if (failure === "wrong-language") {
            const result = await probe(file);
            for (const stream of result.streams)
              if (stream.codec_type === "audio")
                stream.tags = { language: "spa" };
            return result;
          }
        }
        return probe(file);
      };
      const inspect = s.fixture.services.decider.inspect;
      s.fixture.services.decider.inspect = async (input) => {
        const result = await inspect(input);
        return failure === "wrong-movie" && input.offer.key === "bad-content"
          ? {
              ...result,
              fileIndex: null,
              reason: "Downloaded feature is a different movie",
            }
          : result;
      };
      await acquireMovie(
        s.context,
        s.repo.getJob(s.enqueue().job_id!)!,
        s.fixture.services,
      );
      const version = s.repo.movies.version(
        s.repo.movies.target(s.request.targetId)!.active_version_id!,
      )!;
      expect(
        await fs.readFile(
          path.join(s.root, "objects", version.files[0]!.relativePath),
          "utf8",
        ),
      ).toContain("valid-content");
      expect(s.fixture.stats.snatches).toBe(2);
      expect(s.fixture.stats.removals).toBe(0);
      expect(s.fixture.downloads.size).toBe(2);
      const badDownload = [...s.fixture.downloads.values()][0]!;
      expect(
        await fs.readFile(
          path.join(
            s.root,
            "downloads",
            badDownload.location.relativePath,
            "bad-content.mkv",
          ),
          "utf8",
        ),
      ).toContain("bad-content");
    } finally {
      await s.close();
    }
  });
}

test("Plex infrastructure failure retains the current version and does not reacquire unrelated releases", async () => {
  const s = await setup();
  try {
    s.fixture.addOffer("original", 1280);
    await acquireMovie(
      s.context,
      s.repo.getJob(s.enqueue().job_id!)!,
      s.fixture.services,
    );
    const original = s.repo.movies.target(
      s.request.targetId,
    )!.active_version_id;
    s.fixture.addOffer("upgrade", 1920);
    s.fixture.setPlexVerified(false);
    await expect(
      acquireMovie(
        s.context,
        s.repo.getJob(s.enqueue("upgrade").job_id!)!,
        s.fixture.services,
      ),
    ).rejects.toThrow("Plex did not verify");
    expect(s.repo.movies.target(s.request.targetId)!.active_version_id).toBe(
      original,
    );
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.fixture.stats.removals).toBe(0);
    expect(s.repo.movies.publications()).toHaveLength(1);
  } finally {
    await s.close();
  }
});

test("movie replay uses the live transfer and publication over the initial search snapshot", async () => {
  const s = await setup();
  let runtime:
    | Awaited<ReturnType<typeof testWorker>>
    | undefined;
  try {
    s.fixture.addOffer("resumed", 1280);
    const acquisition = s.enqueue();
    const checkpoints = new Map<string, unknown>();
    let interrupted = false;
    const context = {
      ...s.context,
      execution: {
        key: "fixture-replay",
        assertActive() {},
        sleep: async () => {},
        run: async <T>(
          name: string,
          action: () => T | Promise<T>,
        ): Promise<T> => {
          if (checkpoints.has(name)) return checkpoints.get(name) as T;
          const result = await action();
          checkpoints.set(name, structuredClone(result));
          if (name.endsWith(":snatch") && !interrupted) {
            interrupted = true;
            throw new Error("process died after saved snatch");
          }
          return result;
        },
      },
    };
    await expect(
      acquireMovie(
        context,
        s.repo.getJob(acquisition.job_id!)!,
        s.fixture.services,
      ),
    ).rejects.toThrow("process died");
    const { library } = s.fixture.services;
    const verify = library.verify;
    library.verify = async () => { throw new Error("Interrupted after staging"); };
    await expect(acquireMovie(context,s.repo.getJob(acquisition.job_id!)!,s.fixture.services))
      .rejects.toThrow("Interrupted after staging");
    const staged = s.repo.movies.publications()[0]!;
    expect(staged.version_id).toBe(s.repo.movies.importedVersion(acquisition.id)!);
    library.verify = verify;
    await acquireMovie(
      context,
      s.repo.getJob(acquisition.job_id!)!,
      s.fixture.services,
    );
    expect(s.fixture.stats.snatches).toBe(1);
    expect(
      s.repo.movies.target(s.request.targetId)!.active_version_id,
    ).toBe(staged.version_id);
    const next = s.enqueue("upgrade");
    runtime = await testWorker(s.context);
    await runtime.reconcile();
    const deadline = Date.now() + 5000;
    while (s.repo.getJob(next.job_id!)!.status !== "succeeded") {
      if (Date.now() > deadline)
        throw new Error("Movie execution did not finish");
      await Bun.sleep(10);
    }
  } finally {
    await runtime?.stop();
    await s.close();
  }
}, 10_000);

test("partial provider deferrals survive replay and do not consume acquisition attempts or become no-results", async () => {
  const s = await setup();
  try {
    s.fixture.addOffer("deferred-provider", 1280);
    const select = s.fixture.services.decider.select;
    let reviews = 0;
    s.fixture.services.decider.select = input => { reviews++; return select(input); };
    const search = s.fixture.services.search;
    let calls = 0;
    s.fixture.services.search = async (...args) => {
      calls++;
      return calls <= 5
        ? {
            offers: [],
            warnings: ["Provider temporarily disabled"],
            deferred: [
              {
                provider: "recovering-provider",
                retryAt: new Date(Date.now() + 1000).toISOString(),
              },
            ],
          }
        : search(...args);
    };
    const checkpoints = new Map<string, unknown>();
    const sleeps: string[] = [];
    let interrupted = false;
    const context = {
      ...s.context,
      execution: {
        key: "deferred-replay",
        assertActive() {},
        sleep: async (name: string) => {
          sleeps.push(name);
          if (!interrupted) {
            interrupted = true;
            throw new Error("process died during provider wait");
          }
        },
        run: async <T>(
          name: string,
          action: () => T | Promise<T>,
        ): Promise<T> => {
          if (checkpoints.has(name)) return checkpoints.get(name) as T;
          const result = await action();
          checkpoints.set(name, structuredClone(result));
          return result;
        },
      },
    };
    const acquisition = s.enqueue();
    const job = s.repo.getJob(acquisition.job_id!)!;
    await expect(
      acquireMovie(context, job, s.fixture.services),
    ).rejects.toThrow("process died");
    expect(s.fixture.stats.snatches).toBe(0);
    expect(s.repo.movies.acquisition(acquisition.id)?.finished_at).toBeNull();
    await acquireMovie(context, job, s.fixture.services);
    expect(calls).toBe(6);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(
      s.repo.movies.target(s.request.targetId)?.active_version_id,
    ).not.toBeNull();
    expect(checkpoints.has("movie:attempt:0:search:request:0")).toBe(true);
    expect(reviews).toBe(1);
    expect(checkpoints.has("movie:attempt:0:indexer-wave:5:select")).toBe(true);
    expect(
      checkpoints.has("movie:attempt:0:indexer-wave:5:search:request:0"),
    ).toBe(true);
    expect(sleeps[0]).toBe("movie:attempt:0:wait-indexers");
    expect(
      s.repo.movies
        .events(s.request.targetId)
        .some((event) => event.stage === "blocked"),
    ).toBe(false);
  } finally {
    await s.close();
  }
});
