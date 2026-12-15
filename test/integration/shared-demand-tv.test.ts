import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { finalizeJobJournalMigration, openDatabase, runMigrations } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { createPodibleFetchHandler } from "../../src/http";
import { BooksRepo } from "../../src/repo";
import { movieRequestViewSchema } from "../../src/movies/contracts";
import { executeMethod } from "../../src/rpc/framework";
import { createTvRouter } from "../../src/rpc/tv-router";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";

function prepareConverted(db: Database) {
  runMigrations(db);
  finalizeJobJournalMigration(db);
  db.exec("PRAGMA foreign_keys=ON");
  convertApplication(db);
}

function setup(db: Database, root: string) {
  expect(db.query("SELECT name,type FROM sqlite_schema WHERE name IN ('tv_requests','tv_request_episodes') ORDER BY name").all())
    .toEqual([{ name: "tv_request_episodes", type: "view" }, { name: "tv_requests", type: "view" }]);

  const repo = new BooksRepo(db);
  const settings = repo.ensureSettings();
  settings.tv.managedRoot = root;
  settings.tv.plexViewPath = "/server/tv";
  repo.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer", isAdmin: false });
  const token = hashSessionToken("viewer");
  repo.identity.createSession(user.id, token, null, "browser");
  const ctx = { repo, startTime: Date.now(), request: new Request("http://localhost/rpc"),
    session: repo.identity.getSessionByTokenHash(token) };
  const fixture = fixtureTvCatalog();
  const { routes } = createTvRouter({ catalog: fixture.catalog });
  const requestSeason = (viewer = "viewer") => executeMethod(routes.request,
    { ...ctx, session: repo.identity.getSessionByTokenHash(hashSessionToken(viewer)) }, { tmdbId: 70, seasonNumbers: [1] });
  const handler = createPodibleFetchHandler(repo, Date.now(), null);
  async function rpc(method: "myRequest" | "withdraw", requestId: number, viewer = "viewer") {
    const response = await handler(new Request("http://localhost/rpc", {
      method: "POST", headers: { cookie: "podible_session=" + viewer, "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: `tv.${method}`, params: { requestId } }),
    }));
    return response.json();
  }
  function seasonIds(entryId: number) {
    const episodes = repo.tv.entry(entryId)!.episodes;
    return ["tvdb:7001", "tvdb:7002", "tvdb:7003"].map(key => episodes.find(ep => ep.key === key)!.id);
  }
  function checkDemand(requestId: number, targetId: number, episodeIds: number[], source: "direct" | "seerr") {
    const row = repo.tv.requestById(requestId)!;
    const id = `tv:${requestId}`;
    expect(db.query(`SELECT id,item_id,source,user_id,created_at,withdrawn_at FROM lifecycle_demands
      WHERE id=? ORDER BY item_id`).all(id)).toEqual(episodeIds.map(ep => `tv:${targetId}:${ep}`).sort().map(item_id => ({
        id, item_id, source, user_id: user.id, created_at: row.created_at, withdrawn_at: row.withdrawn_at,
      })));
  }
  return { repo, user, fixture, requestSeason, rpc, seasonIds, checkDemand };
}

test("a second viewer joins a TV job and sees progress but not private decisions", async () => {
  using db = new Database(":memory:");
  prepareConverted(db);
  const { repo, requestSeason, rpc } = setup(db, "/fixture");
  const other = repo.identity.upsertUser({ provider:"local",providerUserId:"other",username:"other",isAdmin:false });
  repo.identity.createSession(other.id,hashSessionToken("other"),null,"browser");
  const { request:first } = await requestSeason();
  const original = repo.tv.acquisitions(first.targetId)[0]!;
  repo.tv.decision(original.id,{ ...JSON.parse(original.decision_json!),private:"private-selection" });
  const { request:second } = await requestSeason("other");
  expect(second.requestId).not.toBe(first.requestId);
  expect(second.acquisitions).toMatchObject([{id:original.id,jobId:original.job_id,status:"queued",decision:null}]);
  await rpc("withdraw",first.requestId);
  const detail = await rpc("myRequest",second.requestId,"other");
  expect(detail).toMatchObject({ result:{ request:{ acquisitions:[{id:original.id,status:"queued",error:null}] } } });
  expect(JSON.stringify(detail)).not.toContain("private-selection");
  expect(repo.tv.requestCards(other.id)[0]?.latestJobId).toBe(original.job_id);
  expect(repo.tv.acquisitions(first.targetId)).toHaveLength(1);
});

test.each(["fresh", "converted"])("TV request through publication and renewal shares one catalog with movie and book requests (%s)", async storage => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "shared-demand-tv-")));
  try {
    const file = path.join(root, "app.sqlite");
    if (storage === "converted") {
      using legacy = new Database(file);
      prepareConverted(legacy);
    }
    using db = openDatabase(file);
    const { repo, user, requestSeason, rpc, seasonIds, checkDemand } = setup(db, root);
    const { request } = await requestSeason();
    const { requestId, targetId, entryId } = request;
    expect(request).toMatchObject({ requestedEpisodes: 3, futureEpisodes: 2, withdrawn: false });
    const ids = seasonIds(entryId);
    checkDemand(requestId, targetId, ids, "direct");
    const created = repo.tv.requestById(requestId)!.created_at;
    expect((await requestSeason()).request.requestId).toBe(requestId);
    expect(repo.tv.requestById(requestId)!.created_at).toBe(created);
    expect(repo.tv.acquisitions(targetId)).toHaveLength(1);

    const { services, addOffer, stats } = createFixtureMovieServices(root);
    addOffer("S01E01", 1280);
    const tick = operationDispatcher({ repo, getSettings: () => repo.getSettings(), tvServices: {
      ...services,
      search: () => services.search(fixtureMovie),
      library: { scan: () => services.library.scan(),
        verify: (_, files) => services.library.verify(fixtureMovie, files.map(file => file.serverPath)) },
      decider: () => ({
        select: async ({ offers }) => ({ offer: offers[0] ?? null, reason: "Fixture S01E01" }),
        inspect: async ({ files, episodes }) => {
          expect(episodes.map(ep => ep.id)).toEqual([ids[0]!]);
          return { files: [{ fileIndex: files[0]!.index, episodeIds: [ids[0]!],
            facts: { identityVerified: true, cut: null, source: "web", proper: false }, reason: "Fixture S01E01" }],
            reason: "One aired episode" };
        },
      }),
    } });
    const jobId = request.acquisitions[0]!.jobId!;
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline && repo.getJobStatus(jobId) === "queued") {
      repo.operations.signalTransfers();
      if (!await tick()) await Bun.sleep(5);
    }
    expect(repo.getJob(jobId)).toMatchObject({ status: "succeeded" });
    expect(stats.snatches).toBe(1);
    expect(db.query(`SELECT count(*) FROM lifecycle_acquisition_transfers t
      JOIN lifecycle_transfer_files f ON t.transfer_id=f.transfer_id`).values()).toEqual([[1]]);
    expect(db.query(`SELECT a.status,a.reason,m.item_id FROM lifecycle_acquisitions a
      JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id`).values())
      .toEqual([["finished", "initial", `tv:${targetId}:${ids[0]}`]]);
    expect(repo.tv.activeEpisodes(targetId).map(ep => ep.episode_id)).toEqual([ids[0]!]);
    expect(await rpc("myRequest", requestId)).toMatchObject({ result: { request: { availableEpisodes: 1 } } });

    // Exercise colliding numeric keys in one worker database. A catalog-only
    // import also has a real request and source, but needs no new transfer.
    const book = repo.catalog.createBook({ title: "Atlas", author: "A. Writer" });
    repo.catalog.recordRequest(book.id, user.id);
    const release = repo.bookReleases.create({ bookId: book.id, provider: "fixture", title: "Atlas",
      mediaType: "ebook", infoHash: "a".repeat(40), url: "fixture", status: "imported" });
    const edition = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
    repo.assets.addAsset({ bookId: book.id, manifestationId: edition.id, sourceReleaseId: release.id,
      kind: "single", mime: "application/epub+zip", totalSize: 10,
      files: [{ path: "atlas.epub", size: 10, start: 0, end: 10, durationMs: 0 }] });

    const movie = createFixtureMovieServices(root);
    movie.addOffer("film", 1280);
    const settings = repo.getSettings();
    settings.movies.managedRoot = root;
    settings.movies.plexViewPath = "/server/movies";
    repo.updateSettings(settings);
    const handler = createPodibleFetchHandler(repo, Date.now(), null, { movieServices: movie.services });
    const response = await handler(new Request("http://localhost/rpc", {
      method: "POST", headers: { cookie: "podible_session=viewer", "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "movies.request", params: { tmdbId: fixtureMovie.tmdbId } }),
    }));
    const body = await response.json() as { result: { request: unknown } };
    const film = movieRequestViewSchema.parse(body.result.request);
    const dispatch = operationDispatcher({ repo, getSettings: () => repo.getSettings(), movieServices: movie.services });
    const until = Date.now() + 5000;
    while (Date.now() < until && repo.getJobStatus(film.job!.id) === "queued") {
      repo.operations.signalTransfers();
      if (!await dispatch()) await Bun.sleep(5);
    }
    expect(repo.getJobStatus(film.job!.id)).toBe("succeeded");
    const available = () => db.query(`SELECT DISTINCT p.item_id FROM lifecycle_publications p
      JOIN lifecycle_demands d USING(item_id)
      JOIN lifecycle_file_sources f USING(item_id,version_id)
      JOIN lifecycle_acquisition_releases r USING(acquisition_id)
      WHERE d.withdrawn_at IS NULL AND p.status='active' ORDER BY p.item_id`).values();
    const video = [[`movie:${film.targetId}`],[`tv:${targetId}:${ids[0]}`]];
    expect(available()).toEqual([[`ebook:${book.id}`], ...video]);
    expect(repo.catalog.deleteBook(book.id)).toBe(true);
    expect(available()).toEqual(video);
    expect(db.query("SELECT count(*) FROM lifecycle_versions").values()).toEqual([[2]]);

    expect(await rpc("withdraw", requestId)).toMatchObject({ result: { request: { withdrawn: true } } });
    checkDemand(requestId, targetId, ids, "direct");
    expect((await requestSeason()).request).toMatchObject({ requestId, withdrawn: false, availableEpisodes: 1 });
    expect(repo.tv.requestById(requestId)!.created_at).not.toBe(created);
    checkDemand(requestId, targetId, ids, "direct");
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
}, 15000);

test("Seerr extends the original TV demand without renewing a withdrawn request", async () => {
  const db = new Database(":memory:");
  try {
    prepareConverted(db);
    const { repo, user, fixture, rpc, seasonIds, checkDemand } = setup(db, "");
    const entry = fixture.entry();
    const approve = (key: string) => repo.tv.requestApproved({
      userId: user.id, entry, policy: repo.getSettings().movies.qualityPolicy, episodeKeys: [key],
      origin: { instance: "fixture", externalRequestId: 42, source: { key } },
    });
    const { requestId, targetId, entryId } = approve("tvdb:7001");
    const ids = seasonIds(entryId);
    const original = repo.tv.requestById(requestId)!;
    const origin = repo.tv.origin("fixture", 42, entryId);
    expect(() => repo.transaction(() => {
      approve("tvdb:7002");
      throw new Error("Abort import");
    })).toThrow("Abort import");
    expect(repo.tv.origin("fixture", 42, entryId)).toEqual(origin);
    checkDemand(requestId, targetId, ids.slice(0, 1), "seerr");
    expect(approve("tvdb:7002").requestId).toBe(requestId);
    expect(repo.tv.requestById(requestId)).toEqual(original);
    checkDemand(requestId, targetId, ids.slice(0, 2), "seerr");
    expect(await rpc("withdraw", requestId)).toMatchObject({ result: { request: { withdrawn: true } } });
    const withdrawn = repo.tv.requestById(requestId)!;
    expect(withdrawn.withdrawn_at).not.toBeNull();
    expect(approve("tvdb:7003")).toMatchObject({ requestId, episodeIds: ids });
    expect(repo.tv.requestById(requestId)).toEqual(withdrawn);
    expect(repo.tv.activeRequestCount(targetId)).toBe(0);
    checkDemand(requestId, targetId, ids, "seerr");
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { db.close(); }
});
