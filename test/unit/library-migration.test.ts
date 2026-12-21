import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { videoTarget, videoAttempt } from "../fixtures/current-inventory";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { fixtureFacts } from "../fixtures/movie-services";
import { defaultSettings } from "@podible/application/settings";
import { planLibraryMigration, previewLibraryMigration, readMigrationCoverage } from "../../src/media/library-migration";

test("migration inventories preserve unknowns, source numbering and paging without commands or file claims", async () => {
  const requests: { path: string; method: string; key: string | null }[] = [];
  const server = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch(request) {
    const url = new URL(request.url);
    requests.push({ path: url.pathname, method: request.method, key: request.headers.get("X-Api-Key") });
    if (url.pathname === "/radarr/api/v3/movie") return Response.json([
      { id: 1, tmdbId: 42, title: "Zed", monitored: true, hasFile: true, path: "/secret/media" },
      { id: 2, tmdbId: 0, title: "Alpha", monitored: false, hasFile: false },
      { id: 3, title: "Unknown" },
    ]);
    if (url.pathname === "/sonarr/api/v3/series") return Response.json([
      { id: 4, tvdbId: 98, title: "Series", monitored: true, statistics: { episodeFileCount: 24 }, path: "/secret/shows" },
    ]);
    return new Response("Forbidden", { status: 403 });
  } });
  try {
    const settings = defaultSettings();
    settings.movies.shadow.radarrUrl = `${server.url.origin}/radarr`;
    settings.movies.shadow.radarrApiKey = "private-key";
    settings.tv.sonarrUrl = `${server.url.origin}/sonarr`;
    settings.tv.sonarrApiKey = "other-private-key";
    const first = await previewLibraryMigration(settings, { source: "radarr", limit: 2 });
    expect(first).toMatchObject({ total: 3, monitored: 1, withFiles: 1, withoutIdentity: 2, nextOffset: 2 });
    expect(first.items.map(item => item.title)).toEqual(["Alpha", "Unknown"]);
    expect(first.items[1]).toMatchObject({ catalogId: null, monitored: null, filesReported: null });
    const second = await previewLibraryMigration(settings, { source: "radarr", offset: 2, limit: 2 });
    expect(second.nextOffset).toBeNull();
    expect(second.items[0]).toMatchObject({ title: "Zed", catalogId: 42, filesReported: true });
    const tv = await previewLibraryMigration(settings, { source: "sonarr" });
    expect(tv.items[0]).toMatchObject({ catalog: "tvdb", catalogId: 98, episodeFiles: 24, filesReported: true });
    expect(JSON.stringify([first, second, tv])).not.toMatch(/private-key|secret|path|plex|available/i);
    expect(requests).toEqual([
      { path: "/radarr/api/v3/movie", method: "GET", key: "private-key" },
      { path: "/radarr/api/v3/movie", method: "GET", key: "private-key" },
      { path: "/sonarr/api/v3/series", method: "GET", key: "other-private-key" },
    ]);
  } finally { await server.stop(true); }
});

test("migration refuses redirects, invalid schemas and oversized responses without exposing upstream secrets", async () => {
  const settings = defaultSettings();
  settings.movies.shadow.radarrUrl = "https://upstream.invalid/base";
  settings.movies.shadow.radarrApiKey = "private-key";
  for (const response of [new Response(null, { status: 302, headers: { Location: "https://elsewhere.invalid/" } }),
    new Response("private-key", { status: 401 }), Response.json([{ id: 1, title: "Bad", statistics: { episodeFileCount: -1 } }]),
    new Response("x".repeat(16 * 1024 * 1024 + 1))]) {
    let calls = 0;
    const fetcher = Object.assign(async (_url: unknown, init?: RequestInit) => {
      calls++;
      expect(init?.redirect).toBe("manual");
      return response;
    }, { preconnect: fetch.preconnect }) as typeof fetch;
    await expect(previewLibraryMigration(settings, { source: "radarr" }, { fetcher })).rejects.toThrow("Nothing was changed");
    expect(calls).toBe(1);
  }
});

test("joint scan preserves partial failure and uses exact IDs without claiming file availability or exposing upstream fields", async () => {
  const settings = defaultSettings();
  settings.storageRoot = process.cwd();
  settings.movies.shadow.radarrUrl = "https://radarr.invalid/base";
  settings.movies.shadow.radarrApiKey = "test-key";
  settings.tv.sonarrUrl = "https://sonarr.invalid";
  settings.tv.sonarrApiKey = "other-key";
  const seen: string[] = [];
  const options = { now: () => 0, fetcher: Object.assign(async (url: URL, input: RequestInit) => {
    expect(input.method).toBe("GET");
    expect(input.redirect).toBe("manual");
    seen.push(url.pathname);
    if (url.hostname === "sonarr.invalid") return new Response("other-key", { status: 503 });
    return Response.json([
      { id: 1, tmdbId: 123, title: "With existing media", monitored: true, hasFile: true, path: "/private/media" },
      { id: 2, tmdbId: 456, title: "Wanted", monitored: true, hasFile: false },
      { id: 3, tmdbId: 101, title: "First duplicate", monitored: true, hasFile: true },
      { id: 4, tmdbId: 101, title: "Second duplicate", monitored: true, hasFile: true },
      { id: 5, title: "No ID", monitored: true, hasFile: true },
      { id: 6, tmdbId: 999, title: "No status" },
    ]);
  }, { preconnect: fetch.preconnect }) as typeof fetch };
  const plan = await planLibraryMigration(settings, { sources: ["radarr", "sonarr"] }, (source, ids) => {
    expect(source).toBe("radarr");
    expect(new Set(ids)).toEqual(new Set([123, 456, 101, 999]));
    return [{ catalogId: 123, candidates: 1, recordedFiles: 1 }, { catalogId: 101, candidates: 1, recordedFiles: 1 }];
  }, options);
  expect(seen.sort()).toEqual(["/api/v3/series", "/base/api/v3/movie"]);
  expect(plan).toMatchObject({ mode: "preview-only", destination: { state: "known" },
    sources: [
      { source: "radarr", state: "scanned", total: 6, withFiles: 4, withRecordedMedia: 1, wantedWithoutFiles: 1, identityReview: 3, unknownStatus: 1, fileChecks: 4 },
      { source: "sonarr", state: "unavailable" },
    ],
  });
  const radarr = plan.sources[0]!;
  if (radarr.state !== "scanned") throw new Error("Expected Radarr inventory");
  expect(radarr.review.map(row => [row.reason, row.recordedFiles])).toEqual([
    ["missing-identity", null], ["ambiguous-identity", null], ["ambiguous-identity", null],
    ["unknown-source-status", 0], ["check-files", 1], ["carry-wanted", 0],
  ]);
  expect(JSON.stringify(plan)).not.toMatch(/test-key|other-key|\/private\/media|sonarr\.invalid/);
});

test("coverage selects the real TMDB and unscoped TVDB IDs and counts distinct active episodes", () => {
  using db = openDatabase(":memory:");
  db.exec(`
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES (1,10,'{}',''),(2,11,'{}','');
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES (1,'a','{}',''),(2,'b','{}','');
    INSERT INTO tv_entry_refs(entry_id,provider,instance,external_id,source) VALUES
      (1,'tvdb','','10','source'),(1,'tvdb','','11','source'),(2,'tvdb','','11','source'),(2,'tvdb','local','99','source');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES (1,'ep','{}','');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES (1,1);
  `);
  const repo = testStores(db);
  videoTarget(db,"movie",1,1,"policy");
  videoAttempt(db,"movie",1,1);
  const film = repo.movies.recordVersion(1,fixtureFacts(),[{id:"film",relativePath:"film.mkv",sizeBytes:99,probe:{}}]);
  publishFixtureMovie(repo.movies,1,film,0);
  for (const id of [1,2]) {
    videoTarget(db,"tv",1,id,"policy-" + id);
    videoAttempt(db,"tv",id,id);
    const version = repo.tv.recordVersion(id,{identityVerified:true},
      [{id:"ep",relativePath:"ep.mkv",sizeBytes:99,probe:{},episodeIds:[1]}]);
    repo.tv.stagePublication(id,version);
    repo.tv.promotePublication(id,version,0, {verified:["tv:"+id+":"+1]});
  }
  expect(readMigrationCoverage(db, "radarr", [10, 11, 99])).toEqual([
    { catalogId: 10, candidates: 1, recordedFiles: 1 }, { catalogId: 11, candidates: 1, recordedFiles: 0 },
  ]);
  const tv = readMigrationCoverage(db, "sonarr", [10, 11, 99]);
  expect(tv).toEqual([{ catalogId: 10, candidates: 1, recordedFiles: 1 }, { catalogId: 11, candidates: 2, recordedFiles: 1 }]);
});
