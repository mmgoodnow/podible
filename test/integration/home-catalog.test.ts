import { requestFixtureSeasons } from "../fixtures/video-state";
import { expect, spyOn, test } from "bun:test";
import { createTRPCClient, httpLink } from "@trpc/client";
import type { AppRouter } from "../../src/trpc";
import { createPodibleFetchHandler } from "../../src/http";
import { createBookSpaData } from "../fixtures/book-spa-data";
import { publishRailMovie, publishRailTv } from "../fixtures/home-rails-data";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

test("typed HTTP catalog rails share publications, not private requests, and reject anonymous/oversized reads", async () => {
  const data = await createBookSpaData();
  try {
    const { repo, db, admin } = data;
    publishRailMovie(repo, db, admin.id, 900, "A shared movie", "2026-10-01T00:00:00Z");
    publishRailTv(repo, db, admin.id, 901, "A shared series", "2026-10-02T00:00:00Z", "2026-10-02");
    repo.movies.request(admin.id, { ...fixtureMovie, tmdbId: 902, title: "Private pending movie" }, repo.settings.ensureSettings().movies.qualityPolicy);
    requestFixtureSeasons(repo.tv, admin.id, { ...fixtureTvEntry(), key: "tvdb:903", tmdbId: 903, tvdbId: 903, title: "Private pending TV" }, repo.settings.ensureSettings().movies.qualityPolicy, [2]);
    const handle = createPodibleFetchHandler(repo.db, Date.now());
    const client = createTRPCClient<AppRouter>({ links: [httpLink({ url: "http://localhost/api/trpc", headers: { cookie: "podible_session=book-spa-reader" },
      fetch: async (url, init) => { const r = await handle(new Request(String(url), init)); return { ok: r.ok, status: r.status, headers: r.headers, json: () => r.json() }; } })] });
    const before = db.query("SELECT total_changes() AS n").get();
    const result = await client.catalog.recent.query({ limit: 2 });
    expect(result.books.map(b => b.title)).toEqual(["Piranesi"]);
    expect(result.movies.map(m => m.title)).toEqual(["A shared movie"]);
    expect(result.tv.map(m => m.title)).toEqual(["A shared series"]);
    const privateRequests = await client.requests.list.query({});
    expect(privateRequests.requests).toEqual([]);
    expect(JSON.stringify(result)).not.toMatch(/Private pending|libraryRoot|acquisition|requestId|apiKey|token|relativePath/);
    expect(db.query("SELECT total_changes() AS n").get()).toEqual(before);
    await expect(client.catalog.recent.query({ limit: 21 })).rejects.toThrow();
    for (const [procedure, input] of [["catalog.recent", {}], ["catalog.discovery", {}], ["catalog.backdrop", { kind: "tv", tmdbId: 901 }]] as const) {
      const response = await handle(new Request(`http://localhost/api/trpc/${procedure}?input=${encodeURIComponent(JSON.stringify(input))}`));
      expect(response.status).toBe(401);
      expect(response.headers.get("cache-control")).toBe("no-store");
    }
  } finally { await data.close(); }
});

test("typed discovery reuses configured credentials and sanitizes a partial remote failure", async () => {
  const data = await createBookSpaData();
  const calls: string[] = [];
  const upstream = spyOn(globalThis, "fetch").mockImplementation(Object.assign(async (input: Parameters<typeof fetch>[0]) => {
    const url = new URL(String(input)); calls.push(url.pathname);
    if (url.hostname !== "api.themoviedb.org") throw new Error("Unexpected network call");
    return url.pathname.includes("/movie/") ? new Response("super-secret credential upstream body", { status: 503 })
      : Response.json({ results: [{ id: 904, name: "Public discovery series", poster_path: "/public.jpg" }] });
  }, { preconnect: fetch.preconnect }));
  try {
    const settings = data.repo.settings.ensureSettings(); settings.movies.tmdbAccessToken = "home-integration-secret"; data.repo.settings.updateSettings(settings);
    const handle = createPodibleFetchHandler(data.repo.db, Date.now());
    const client = createTRPCClient<AppRouter>({ links: [httpLink({ url: "http://localhost/api/trpc", headers: { cookie: "podible_session=book-spa-reader" },
      fetch: async (url, init) => { const r = await handle(new Request(String(url), init)); return { ok: r.ok, status: r.status, headers: r.headers, json: () => r.json() }; } })] });
    const result = await client.catalog.discovery.query({});
    expect(result.movies).toEqual({ unavailable: true, items: [] });
    expect(result.tv.items[0]!.title).toBe("Public discovery series");
    expect(JSON.stringify(result)).not.toMatch(/super-secret|credential|upstream|home-integration-secret/);
    expect(await client.catalog.discovery.query({})).toEqual(result);
    expect(calls.sort()).toEqual(["/3/trending/movie/week", "/3/trending/tv/week"]);
  } finally { upstream.mockRestore(); await data.close(); }
});

test("native backdrop RPC resolves an older title without changing the library or hydrating episodes", async () => {
  const data = await createBookSpaData();
  const calls: string[] = [];
  const upstream = spyOn(globalThis, "fetch").mockImplementation(Object.assign(async (input: Parameters<typeof fetch>[0]) => {
    const url = new URL(String(input));
    calls.push(url.pathname);
    expect(url.origin).toBe("https://api.themoviedb.org");
    return Response.json({ id: 777, name: "Legacy series", original_name: "Legacy series",
      backdrop_path: "/wide.jpg", external_ids: { tvdb_id: 777 }, seasons: [] });
  }, { preconnect: fetch.preconnect }));
  try {
    const settings = data.repo.settings.ensureSettings();
    settings.movies.tmdbAccessToken = "backdrop-fixture";
    data.repo.settings.updateSettings(settings);
    const handle = createPodibleFetchHandler(data.repo.db, Date.now());
    const before = data.db.query("SELECT total_changes() AS n").get();
    const response = await handle(new Request("http://localhost/rpc", { method: "POST",
      headers: { cookie: "podible_session=book-spa-reader", "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "catalog.backdrop", params: { kind: "tv", tmdbId: 777 } }),
    }));
    expect(await response.json()).toMatchObject({ result: { backdropUrl: "https://image.tmdb.org/t/p/w1280/wide.jpg" } });
    expect(calls).toEqual(["/3/tv/777"]);
    expect(data.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  } finally { upstream.mockRestore(); await data.close(); }
});
