import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { acquireMovie } from "../../src/movies/acquisition";
import { queueMovieAcquisition } from "../../src/movies/service";
import { BooksRepo } from "../../src/repo";
import { acquireTv } from "../../src/tv/acquisition";
import { tvRegistration, type TvInspectionStore } from "../../src/tv/inspection";
import type { WorkerContext } from "../../src/worker/context";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { createPackJob, packServices } from "../fixtures/parallel-pilot/pack";

async function fixture(media: "movies" | "tv") {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "blocked-registration-")));
  const db = new Database(":memory:");
  runMigrations(db);
  const repo = new BooksRepo(db);
  const settings = repo.ensureSettings();
  settings[media].managedRoot = root;
  settings[media].plexViewPath = "/view";
  repo.updateSettings(settings);
  const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
  function block(acquisitionId: number, key: string, nativeId: string) {
    const sourceTorrentId = repo[media].bindDownload(acquisitionId, { clientId: "previous", nativeId },
      { rootId: media, relativePath: "previous" }, key);
    repo.releaseHealth.recordConfirmedNuke({ reportId: crypto.randomUUID(), sourceTorrentId, reason: "Bad release" }, admin.id);
  }
  return { root, repo, db, admin, block, ctx: { repo, getSettings: () => settings },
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
  const { acquisition } = queueMovieAcquisition(repo, targetId, "initial");
  const { services, stats, addOffer, downloads } = createFixtureMovieServices(f.root);
  const bad = addOffer("damaged", 1280);
  const run = (execution?: WorkerContext["execution"]) =>
    acquireMovie({ ...ctx, movieServices: services, execution }, repo.getJob(acquisition.job_id!)!, services);
  const { client } = services;
  const ensure = client.ensureAdded;
  client.ensureAdded = async input => {
    await ensure(input);
    throw new Error("Lost reply");
  };
  await expect(run()).rejects.toThrow("Lost reply");
  const block = () => f.block(acquisition.id, bad.key, bad.infoHash!);
  if (timing === "before") {
    block();
    await expect(run({
      key: "legacy", assertActive() {}, async sleep() { throw new Error("Unexpected wait"); },
      async run(name, handler) {
        return name.endsWith(":snatch") ? JSON.parse('{"blocked":true}') : handler();
      },
    })).rejects.toThrow("Cannot reconcile pending registration");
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

test("TV binds a blocked pack after a lost add before resuming selection", async () => {
  await using f = await fixture("tv");
  const job = createPackJob(f.repo);
  const calls: string[] = [];
  const services = packServices({ root: f.root, fault: "adding", trace: event => calls.push(event),
    async checkpoint() { throw new Error("Lost reply"); } });
  const store: TvInspectionStore = {
    beforeAdd(value) { this.adding = tvRegistration.parse(value); },
    bind(value) { calls.push("bound"); this.attachment = value; },
    verifiedPrefill() { throw new Error("Unexpected prefill"); },
    save() { throw new Error("Unexpected inspection"); },
  };
  const run = () => acquireTv(f.ctx, job, services, store);
  await expect(run()).rejects.toThrow("Lost reply");
  const { acquisitionId, offer, cache } = store.adding!;
  f.block(acquisitionId, offer.key, cache.infoHash);
  calls.length = 0;
  await run();
  expect(calls).toEqual(["bound", "search", "select"]);
  expect(store.attachment?.source.ref.nativeId).toBe(cache.infoHash);
  expect(f.repo.tv.torrent(services.client.id, cache.infoHash)).not.toBeNull();
});

test("a converted unbatched TV add can reconcile absence again after interrupted replacement", async () => {
  await using f = await fixture("tv");
  const job = createPackJob(f.repo);
  const services = packServices({root:f.root,fault:"adding",trace() {},async checkpoint() {}});
  let adds = 0, checks = 0;
  services.client.ensureAdded = async () => { adds++; throw new Error("Lost reply"); };
  services.client.inspect = async () => { checks++; throw new TorrentNotFoundError(); };
  const store: TvInspectionStore = {
    beforeAdd(value) { this.adding = tvRegistration.parse(value); },
    bind() { throw new Error("No torrent to bind"); },
    verifiedPrefill() { throw new Error("Unexpected prefill"); },
    save() { throw new Error("Unexpected inspection"); },
  };
  const run = () => acquireTv(f.ctx,job,services,store);
  await expect(run()).rejects.toThrow("Lost reply");
  const { acquisitionId, offer, cache, episodeIds } = store.adding!;
  convertApplication(f.db);
  f.block(acquisitionId,offer.key,cache.infoHash);
  const search = services.search;
  services.search = async () => { throw new Error("Lost replacement search"); };
  await expect(run()).rejects.toThrow("Lost replacement search");
  services.search = search;
  await run();
  expect(adds).toBe(1);
  expect(checks).toBe(2);
  expect(f.db.query(`SELECT count(*),count(DISTINCT reference) FROM lifecycle_events
    WHERE event='candidate-rejected'`).values()).toEqual([[episodeIds.length,1]]);
  expect(f.repo.tv.torrent(services.client.id,cache.infoHash)).toBeNull();
});
