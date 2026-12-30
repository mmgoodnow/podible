import { storeVideo, requestFixtureSeasons, stageVideo, publishVideo, clearVideo } from "../fixtures/video-state";
import { finishFixtureVideo } from "../fixtures/pressure";
import { forMovieAdmission } from "../fixtures/inputs";
import { storedTvAttempt } from "../fixtures/jobs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { randomUUID } from "node:crypto";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { fixtureMovie, fixtureFacts } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

test("shared local catalog is user-safe, published-only, bounded and independent of providers", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db), settings = repo.settings.ensureSettings();
  const owner = repo.identity.upsertUser({ provider: "local", providerUserId: "catalog-owner", username: "Private owner", isAdmin: false });
  const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "catalog-reader", username: "Reader", isAdmin: false });
  repo.identity.createSession(reader.id, hashSessionToken("catalog-reader"), null, "browser");
  const addMovie = (tmdbId: number, title: string, publish: boolean) => {
    const requested = repo.movies.request(owner.id, { ...fixtureMovie, tmdbId, title }, settings.movies.qualityPolicy);
    if (publish) {
      const acquisition = queueMovieAcquisition(forMovieAdmission(repo), requested.targetId, "initial").acquisition;
      const fileId = randomUUID();
      const version = storeVideo(repo.movies, acquisition.id, fixtureFacts(), [{ id: fileId, relativePath: `files/${fileId.slice(0, 2)}/${fileId}.mkv`, sizeBytes: 10, probe: {} }]);
      publishFixtureMovie(repo.movies, requested.targetId, version, 0);
      finishFixtureVideo(repo, "movie", acquisition.id);
    }
  };
  addMovie(11, "Shared Movie", true);
  addMovie(12, "Private Pending Movie", false);
  addMovie(13, "Shared Second Movie", true);
  const posterUrl = "https://artworks.thetvdb.com/banners/posters/700.jpg";
  const backdropUrl = "https://image.tmdb.org/t/p/w1280/wide.jpg";
  const tv = requestFixtureSeasons(repo.tv, owner.id, { ...fixtureTvEntry(), posterUrl, backdropUrl }, settings.movies.qualityPolicy, [1]);
  repo.tv.upsertEntry({ ...fixtureTvEntry(), posterUrl });
  const acquisition = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial" }).primary!).acquisition;
  const fileId = randomUUID();
  const version = storeVideo(repo.tv, acquisition.id, { identityVerified: true }, [{ id: fileId, relativePath: `files/${fileId.slice(0, 2)}/${fileId}.mkv`, sizeBytes: 10, probe: {}, episodeIds: [tv.episodeIds[0]!] }]);
  stageVideo(repo.tv, tv.targetId, version, 0);
  publishVideo(repo.tv, tv.targetId, version, 0, {verified:["tv:"+tv.targetId+":"+tv.episodeIds[0]!]});
  clearVideo(repo.tv, tv.targetId, version);
  finishFixtureVideo(repo, "tv", acquisition.id);
  requestFixtureSeasons(repo.tv, owner.id, { ...fixtureTvEntry(), key: "tvdb:800", tvdbId: 800, tmdbId: 80, title: "Private pending TV" }, settings.movies.qualityPolicy, [2]);
  const handle = createPodibleFetchHandler(repo.db, Date.now());
  async function rpc(method: string, params = {}, signedIn = true) {
    return (await (await handle(new Request("http://localhost/rpc", { method: "POST", headers: {
      "content-type": "application/json", ...(signedIn ? { cookie: "podible_session=catalog-reader" } : {}),
    }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) }))).json()) as any;
  }
  try {
    expect((await rpc("catalog.available", {}, false)).error.code).toBe(-32001);
    const limited = (await rpc("catalog.available", { query: "", limit: 1 })).result;
    expect(limited.movies).toHaveLength(1); expect(limited.movieTruncated).toBe(true);
    const all = (await rpc("catalog.available")).result;
    expect(all.movies.map((m: any) => m.title).sort()).toEqual(["Shared Movie", "Shared Second Movie"]);
    expect(all.tv).toHaveLength(1);
    expect(all.tv[0]).toMatchObject({ title: "A Work", availableEpisodes: 1, posterUrl, backdropUrl, tmdbId: 70 });
    expect((await rpc("catalog.available", { query: "Another Title" })).result.tv).toHaveLength(1);
    expect(JSON.stringify(all)).not.toContain("Private");
    expect(JSON.stringify(all)).not.toContain("requestId");
    expect((await rpc("catalog.available", { query: "SECOND" })).result.movies.map((m: any) => m.title)).toEqual(["Shared Second Movie"]);
    expect((await rpc("catalog.available", { query: "%" })).result.movies).toEqual([]);
    expect((await rpc("catalog.available", { limit: 101 })).error.code).toBe(-32602);
    const movie = await rpc("movies.get", { tmdbId: 11 });
    expect(movie.result).toMatchObject({ movie: { title: "Shared Movie" }, requests: [], availableInLibrary: true });
    const followed = await rpc("movies.request", { tmdbId: 11 });
    expect(followed.result.request.available).toBe(true);
    const detail = (await rpc("catalog.tvEntry", { entryId: tv.entryId })).result;
    expect(detail.availableEpisodes).toBe(1); expect(detail.entry.title).toBe("A Work"); expect(detail.entry.posterUrl).toBe(posterUrl);
    expect(JSON.stringify(detail)).not.toContain("Private owner");
    expect((await rpc("catalog.tvEntry", { entryId: 999 })).error.code).toBe(-32602);
    const routes = await handle(new Request("http://localhost/tv/library/1"));
    expect(routes.status).toBe(200);
    db.query("UPDATE tv_entries SET metadata_json=json_remove(metadata_json,'$.posterUrl') WHERE id=?").run(tv.entryId);
    expect((await rpc("catalog.available")).result.tv[0].posterUrl).toBeNull();
    expect((await rpc("catalog.tvEntry", { entryId: tv.entryId })).result.entry.posterUrl).toBeNull();
  } finally { db.close(); }
});
