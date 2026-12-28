import { videoClock, videoProviders } from "../fixtures/video-providers";
import { forScreenWithdrawal } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { movieRequestViewSchema } from "../../src/movies/contracts";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { createFixtureSeerrSource, seerrRequest } from "../fixtures/seerr";

async function setup() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "shared-demand-movies-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  expect(db.query("SELECT type FROM sqlite_schema WHERE name='movie_requests'").get()).toBeNull();
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = root;
  settings.movies.plexViewPath = "/fixture/movies";
  settings.movies.seerr = { url: "https://seerr.invalid", apiKey: "fixture", pollIntervalMinutes: 1 };
  repo.settings.updateSettings(settings);
  const external = seerrRequest(100);
  const feed = createFixtureSeerrSource([external]);
  const owner = repo.identity.upsertUser({
    provider: "plex", providerUserId: String(external.requestedBy.plexId), username: "owner", isAdmin: false,
  });
  const other = repo.identity.upsertUser({
    provider: "local", providerUserId: "other", username: "other", isAdmin: false,
  });
  for (const user of [owner, other])
    repo.identity.createSession(user.id, hashSessionToken(user.username), null, "browser");
  const fixture = createFixtureMovieServices(root);
  fixture.addOffer("original", 1280);
  const handler = createPodibleFetchHandler(repo.db, Date.now(), null, { movieServices: fixture.services });
  async function rpc(method: string, params: unknown, token = "owner") {
    const response = await handler(new Request("http://localhost/rpc", {
      method: "POST",
      headers: { cookie: `podible_session=${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    }));
    const body = await response.json() as { error?: unknown; result?: { request: unknown } };
    expect(body.error).toBeUndefined();
    return movieRequestViewSchema.parse(body.result?.request);
  }
  const tick = operationDispatcher({
    db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services, seerrSource: feed.source,
  });
  async function runReceipt(jobId: number) {
    using clock = videoClock(db);
    using ports = videoProviders({ movie: fixture.services });
    for (let turn = 0; turn < 20; turn++) {
      const job = repo.jobs.getJob(jobId)!;
      if (job.status !== "queued" && job.status !== "running") break;
      clock.advance();
      if (!await tick()) break;
    }
    expect(repo.jobs.getJob(jobId)).toMatchObject({ status: "succeeded" });
  }
  const runMovie = (acquisition: { id:number }) => runReceipt(repo.jobs.acquisitionReceipt("movie:"+acquisition.id));
  const claims = () => db.query(`SELECT id,item_id,source,user_id,created_at,withdrawn_at
    FROM lifecycle_demands WHERE id LIKE 'movie:%' ORDER BY user_id`).all();
  const request = (token?: string) => rpc("movies.request", { tmdbId: fixtureMovie.tmdbId }, token);
  return {
    db, repo, fixture, feed, external, owner, other, rpc, runReceipt, runMovie, claims, request,
    async [Symbol.asyncDispose]() {
      db.close();
      await fs.rm(root, { recursive: true, force: true });
    },
  };
}

test("movie eviction and repeat request change shared presence without changing membership", async () => {
  await using f = await setup();
  const { id, targetId } = await f.request();
  const key = { namespace: "movie-target", id: String(targetId) };
  const store = f.repo.itemJobs.store;
  const target = f.repo.movies.target(targetId)!;
  const check = (evicted: boolean) => {
    expect(f.repo.movies.demand(target).evicted).toBe(evicted);
    expect(store.item("movie:" + targetId)).toMatchObject({ claims: 1, evicted });
  };
  check(false);
  f.repo.retention.evict(key, { expectedRevision: f.repo.retention.get(key)!.revision, reason: "Storage pressure" });
  check(true);
  expect((await f.request()).id).toBe(id);
  check(false);
});

test("movie RPC shares work across claims and publishes an acquisition and upgrade after demand cutover", async () => {
  await using f = await setup();
  const first = await f.request();
  const { id: requestId, targetId } = first;
  expect(await f.request()).toMatchObject({ id: requestId, createdAt: first.createdAt });
  const other = await f.request("other");
  expect(other.acquisition!.id).toBe(first.acquisition!.id);
  const claim = {
    id: `movie:${requestId}`, item_id: `movie:${targetId}`, user_id: f.owner.id,
    source: "direct", created_at: first.createdAt, withdrawn_at: null,
  };
  expect(f.claims()).toEqual([claim, {
    ...claim, id: `movie:${other.id}`, user_id: f.other.id, created_at: other.createdAt,
  }]);
  expect((await f.rpc("requests.withdraw", { requestId: other.id }, "other")).state).toBe("withdrawn");
  expect(f.claims()[1]).toMatchObject({ withdrawn_at: expect.any(String) });
  expect(f.repo.movies.activeRequestCount(targetId)).toBe(1);

  const activeVersion = () => f.repo.movies.version(f.repo.movies.target(targetId)!.active_version_id!)!;
  await f.runMovie(first.acquisition!);
  const original = activeVersion();
  expect(original.facts.width).toBe(1280);
  f.fixture.clearOffers();
  f.fixture.addOffer("better", 1920);
  const upgrade = await f.rpc("requests.checkUpgrade", { requestId });
  expect(upgrade).toMatchObject({ available: true, upgrading: true });
  await f.runMovie(upgrade.acquisition!);
  expect(activeVersion().id).not.toBe(original.id);
  expect(activeVersion().facts.width).toBe(1920);
  expect(f.fixture.stats.snatches).toBe(2);
  expect(f.db.query(`SELECT a.reason,count(DISTINCT f.file_id) FROM lifecycle_acquisitions a
    JOIN lifecycle_acquisition_transfers t ON t.acquisition_id=a.id
    JOIN lifecycle_transfer_files f ON f.transfer_id=t.transfer_id GROUP BY a.reason ORDER BY a.reason`).values())
    .toEqual([["initial",1],["upgrade",1]]);
  expect(f.db.query(`SELECT a.status,a.reason,m.item_id FROM lifecycle_acquisitions a
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id ORDER BY a.reason`).values())
    .toEqual([["finished", "initial", "movie:" + targetId], ["finished", "upgrade", "movie:" + targetId]]);
  expect(await f.rpc("requests.get", { requestId })).toMatchObject({ state: "available", upgrading: false });
  expect(f.claims()[0]).toEqual(claim);

  const renewed = await f.request("other");
  expect(renewed.id).toBe(other.id);
  expect(renewed.createdAt).not.toBe(other.createdAt);
  expect(f.claims()[1]).toMatchObject({ id: `movie:${other.id}`, created_at: renewed.createdAt, withdrawn_at: null });
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
}, 15_000);

test("withdrawal cannot cancel a writer whose command names a different acquisition", async () => {
  await using f = await setup();
  const { id, acquisition } = await f.request();
  const receipt = f.repo.jobs.acquisitionReceipt("movie:"+acquisition!.id);
  const before = f.claims();
  f.db.run("UPDATE operations SET input_json=json_set(input_json,'$.acquisitionId',999) WHERE receipt=?", [receipt]);
  expect(() => withdrawMediaRequest(forScreenWithdrawal(f.repo),"movies",id)).toThrow("Invalid withdrawal writer");
  expect(f.claims()).toEqual(before);
  expect(f.repo.jobs.getJobStatus(receipt)).toBe("queued");
  expect(f.repo.jobs.listJobsByType("movie_reconcile")).toHaveLength(0);
});

test("last movie withdrawal commits demand, cancellation and reconciliation together", async () => {
  await using f = await setup();
  const { id: requestId, targetId, acquisition } = await f.request();
  const receipt = f.repo.jobs.acquisitionReceipt("movie:"+acquisition!.id);
  const before = f.claims();
  expect(() => f.repo.jobs.transaction(() => {
    withdrawMediaRequest(forScreenWithdrawal(f.repo), "movies", requestId);
    throw new Error("abort withdrawal");
  })).toThrow("abort withdrawal");
  expect(f.claims()).toEqual(before);
  expect(f.repo.jobs.getJobStatus(receipt)).toBe("queued");
  expect(f.repo.movies.latestAcquisition(targetId)?.finished_at).toBeNull();
  expect(f.db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["open"]]);
  expect(f.repo.jobs.listJobsByType("movie_reconcile")).toHaveLength(0);

  await f.rpc("requests.withdraw", { requestId });
  await f.rpc("requests.withdraw", { requestId });
  expect(f.claims()[0]).toMatchObject({ withdrawn_at: expect.any(String) });
  expect(f.repo.jobs.getJobStatus(receipt)).toBe("cancelled");
  expect(f.db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["cancelled"]]);
  expect(f.db.query("SELECT count(*) FROM lifecycle_events WHERE event='cancelled'").values()).toEqual([[1]]);
  expect(f.repo.movies.latestAcquisition(targetId)?.finished_at).toEqual(expect.any(String));
  expect(f.repo.jobs.listJobsByType("movie_reconcile")).toHaveLength(1);
});

test("Seerr and direct movie requests withdraw independently and replay never restores withdrawn demand", async () => {
  await using f = await setup();
  const first = await f.request();
  const sync = () => f.runReceipt(f.repo.jobs.schedule({
    type: "movie_dual_write_sync", payload: { backfillRequestIds: [f.external.id] },
  }).id);
  await sync();
  const imported = f.repo.movieSeerr.list()[0]!;
  expect(imported.externalRequestId).toBe(f.external.id);
  expect(imported.requestId).not.toBe(first.id);
  expect(f.repo.movies.activeRequestCount(first.targetId)).toBe(1);
  expect(f.claims()).toEqual(expect.arrayContaining([{
    id: `movie:${first.id}`, item_id: `movie:${first.targetId}`, user_id: f.owner.id,
    source: "direct", created_at: first.createdAt, withdrawn_at: null,
  }, {
    id: `movie:${imported.requestId}`, item_id: `movie:${first.targetId}`, user_id: f.owner.id,
    source: "seerr", created_at: expect.any(String), withdrawn_at: null,
  }]));
  await f.rpc("requests.withdraw", { requestId: first.id });
  expect(f.repo.movies.activeRequestCount(first.targetId)).toBe(1);
  expect(f.repo.movies.requestById(imported.requestId)?.withdrawn_at).toBeNull();
  await f.rpc("requests.withdraw", { requestId: imported.requestId });
  const withdrawn = f.claims();
  expect(withdrawn[0]).toMatchObject({ withdrawn_at: expect.any(String) });
  await sync();
  expect(f.claims()).toEqual(withdrawn);
  expect(f.feed.calls.movies).toEqual([fixtureMovie.tmdbId]);
  expect(f.repo.movies.activeRequestCount(first.targetId)).toBe(0);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
}, 15_000);
