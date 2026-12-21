import { forMovieAdmission } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { acquireMovie, acquireTv } from "../fixtures/acquisition-plans";
import { queueMovieAcquisition } from "../../src/movies/service";
import { testStores, type TestStores } from "../fixtures/stores";
import { tvRegistration } from "../../src/tv/inspection";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { createPackJob, packServices } from "../fixtures/parallel-pilot/pack";

async function fixture(media: "movies" | "tv") {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "blocked-registration-")));
  const db = openDatabase(":memory:");
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings[media].managedRoot = root;
  settings[media].plexViewPath = "/view";
  repo.settings.updateSettings(settings);
  const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
  function block(acquisitionId: number, key: string, nativeId: string) {
    const sourceTorrentId = repo[media].bindDownload(acquisitionId, { clientId: "previous", nativeId },
      { rootId: media, relativePath: "previous" }, key);
    repo.releaseHealth.recordConfirmedNuke({ reportId: crypto.randomUUID(), sourceTorrentId, reason: "Bad release" }, admin.id);
  }
  return { root, repo, db, admin, block, ctx: { db: repo.db, getSettings: () => settings },
    async [Symbol.asyncDispose]() {
      db.close();
      await rm(root, { recursive: true, force: true });
    },
  };
}

test.each(["before", "during"])("movie replaces a release blocked %s reconciliation of a lost add", async timing => {
  await using f = await fixture("movies");
  const { repo, ctx } = f;
  const { targetId } = repo.movies.request(f.admin.id, fixtureMovie, ctx.getSettings().movies.qualityPolicy);
  const { acquisition } = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial");
  const { services, stats, addOffer, downloads } = createFixtureMovieServices(f.root);
  const bad = addOffer("damaged", 1280);
  const job = repo.jobs.getJob(acquisition.job_id!)!;
  const run = () => acquireMovie(ctx, job, services);
  const retryNow = () => {
    const id = repo.jobs.getJobExecution(job.id)!.run_id;
    expect(f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready' AND failures>0", [id]).changes).toBe(1);
  };
  const { client } = services;
  const ensure = client.ensureAdded;
  client.ensureAdded = async input => {
    await ensure(input);
    throw new Error("Lost reply");
  };
  await expect(run()).rejects.toThrow("Lost reply");
  retryNow();
  const block = () => f.block(acquisition.id, bad.key, bad.infoHash!);
  if (timing === "before") {
    block();
    const inspect = client.inspect;
    client.inspect = async () => { throw new Error("No authoritative reply"); };
    await expect(run()).rejects.toThrow("No authoritative reply");
    retryNow();
    client.inspect = inspect;
    expect(repo.movies.torrent(client.id, bad.infoHash!)).toBeNull();
  } else {
    const inspect = client.inspect;
    client.inspect = async (ref, files) => {
      const seen = await inspect(ref, files);
      expect(ref.nativeId).toBe(bad.infoHash!);
      client.inspect = inspect;
      block();
      return seen;
    };
  }
  const good = addOffer("replacement", 1920);
  client.ensureAdded = async input => {
    const ref = await ensure(input);
    expect(ref.nativeId).toBe(good.infoHash!);
    return ref;
  };
  await run();
  expect(repo.movies.torrent(client.id, bad.infoHash!)).not.toBeNull();
  expect(downloads.get(bad.infoHash!)?.resumed).toBe(false);
  expect(downloads.get(good.infoHash!)?.resumed).toBe(true);
  expect(stats).toMatchObject({ snatches: 2, probes: 1 });
  expect(repo.movies.target(targetId)!.active_version_id).not.toBeNull();
});

function pendingPack(repo: TestStores, jobId: number) {
  const operation = repo.operations.get(repo.jobs.getJobExecution(jobId)!.run_id)!;
  expect(operation.stage).toBe("register");
  return tvRegistration.parse(JSON.parse(operation.state_json!));
}

test("TV binds a blocked pack after a lost add before resuming selection", async () => {
  await using f = await fixture("tv");
  const job = createPackJob(f.repo);
  const calls: string[] = [];
  const services = packServices({ root: f.root, fault: "adding", trace: event => calls.push(event),
    async checkpoint() { throw new Error("Lost reply"); } });
  const run = () => acquireTv(f.ctx, job, services);
  await expect(run()).rejects.toThrow("Lost reply");
  const { acquisitionId, offer, cache } = pendingPack(f.repo, job.id);
  f.block(acquisitionId, offer.key, cache.infoHash);
  expect(f.repo.tv.torrent(services.client.id, cache.infoHash)).toBeNull();
  const search = services.search;
  services.search = async (...args) => {
    expect(f.repo.tv.acquisitionDownloads(acquisitionId)).toContainEqual(
      expect.objectContaining({ client_id: services.client.id, native_id: cache.infoHash }),
    );
    return search(...args);
  };
  calls.length = 0;
  f.repo.jobs.retryJob(job.id);
  await run();
  expect(calls).toEqual(["search", "select"]);
  expect(f.repo.tv.torrent(services.client.id, cache.infoHash)).not.toBeNull();
});

test("an unbatched TV add retries interrupted settlement only until absence is committed", async () => {
  await using f = await fixture("tv");
  const job = createPackJob(f.repo);
  const services = packServices({root:f.root,fault:"adding",trace() {},async checkpoint() {}});
  let adds = 0, checks = 0;
  services.client.ensureAdded = async () => { adds++; throw new Error("Lost reply"); };
  services.client.inspect = async () => { checks++; throw new TorrentNotFoundError(); };
  const run = () => acquireTv(f.ctx, job, services);
  await expect(run()).rejects.toThrow("Lost reply");
  const { acquisitionId, offer, cache, episodeIds } = pendingPack(f.repo, job.id);
  f.block(acquisitionId,offer.key,cache.infoHash);
  f.db.run(`CREATE TEMP TRIGGER interrupt_settlement BEFORE UPDATE OF stage ON operations
    WHEN OLD.stage='register' AND NEW.stage='acquire'
    BEGIN SELECT RAISE(ABORT, 'Interrupted settlement'); END`);
  f.repo.jobs.retryJob(job.id);
  await expect(run()).rejects.toThrow("Interrupted settlement");
  f.db.run("DROP TRIGGER interrupt_settlement");
  expect(checks).toBe(1);
  expect(pendingPack(f.repo, job.id).cache).toEqual(cache);
  expect(f.db.query("SELECT count(*) FROM lifecycle_events WHERE event='candidate-rejected'").values()).toEqual([[0]]);
  const search = services.search;
  services.search = async () => { throw new Error("Lost replacement search"); };
  f.repo.jobs.retryJob(job.id);
  await expect(run()).rejects.toThrow("Lost replacement search");
  expect(checks).toBe(2);
  services.search = search;
  f.repo.jobs.retryJob(job.id);
  await run();
  expect(adds).toBe(1);
  expect(checks).toBe(2);
  expect(f.db.query(`SELECT count(*),count(DISTINCT reference) FROM lifecycle_events
    WHERE event='candidate-rejected'`).values()).toEqual([[episodeIds.length,1]]);
  expect(f.repo.tv.torrent(services.client.id,cache.infoHash)).toBeNull();
});
