import { videoClock, videoProviders } from "../fixtures/video-providers";
import { expect } from "bun:test";
import type { inferRouterOutputs } from "@trpc/server";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { AcquisitionEvents, acquisitionEventsPath } from "../../src/runtime/acquisition-events";
import type { AppRouter } from "../../src/trpc";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixture } from "../fixtures/pressure";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";

type Wire = inferRouterOutputs<AppRouter>;
type Reply<M> = M extends `${infer R extends keyof Wire}.${infer K}` ? K extends keyof Wire[R] ? Wire[R][K] : never : never;
export const film = { tmdbId: fixtureMovie.tmdbId };

export async function videoFixture() {
  const f = await fixture();
  const { settings, repo, db } = f;
  Object.assign(settings.tv, { managedRoot: join(f.root, "tv"), plexSectionId: "9", plexViewPath: "/fixture/tv" });
  mkdirSync(settings.tv.managedRoot,{recursive:true});
  repo.settings.updateSettings(settings);
  function viewer(username: string) {
    const user = repo.identity.upsertUser({ username, provider: "local", providerUserId: username, isAdmin: false });
    repo.identity.createSession(user.id, hashSessionToken(username), null, "browser");
    return user.id;
  }
  const one = viewer("one"), two = viewer("two");
  repo.identity.createSession(f.user.id, hashSessionToken("admin"), null, "browser");
  const movie = createFixtureMovieServices(settings.movies.managedRoot);
  const catalog = fixtureTvCatalog();
  const entry = catalog.entry();
  for (const ep of entry.episodes) ep.airDate = new Date().toISOString().slice(0,10);
  catalog.setEntry(entry);
  const tv = fixtureServices(settings.tv.managedRoot, undefined, entry);
  const events = new AcquisitionEvents();
  const serve = createPodibleFetchHandler(db, Date.now(), null, {
    movieServices: movie.services, acquisitionEvents: events,
    rpcProviders: { tv: catalog, "admin-web": { transmission: null }, catalog: null },
  });
  const abort = new AbortController();
  const cookie = (user: string) => "podible_session=" + user;
  async function send(method: string, params: object, user: string) {
    const response = await serve(new Request("http://localhost/rpc", {
      method: "POST", headers: { cookie: cookie(user), "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    }));
    expect(response.status).toBe(200);
    const body = await response.json();
    if (method === "adminWeb.ops" && user === "admin") {
      const { storage, ...activity } = (body as { result: Wire["adminWeb"]["ops"] }).result;
      expect(storage.find(store => store.media === "movie")?.root).toBe(settings.movies.managedRoot);
      expect(JSON.stringify(activity)).not.toContain(f.root);
    } else expect(JSON.stringify(body)).not.toContain(f.root);
    return body as { result: unknown; error?: { code: number } };
  }
  async function rpc<M extends string>(method: M, params = {}, user = "one"): Promise<Reply<M>> {
    const body = await send(method, params, user);
    expect(body.error).toBeUndefined();
    return body.result as Reply<M>;
  }
  async function subscribe(user: string) {
    const response = await serve(new Request("http://localhost" + acquisitionEventsPath, {
      signal: abort.signal, headers: { cookie: cookie(user) },
    }));
    expect(response.headers.get("content-type")).toStartWith("text/event-stream");
    const reader = response.body!.getReader();
    const next = async () => {
      let body = "";
      while (!body.includes('data: {"type":"change"}')) {
        const chunk = await reader.read();
        expect(chunk.done).toBe(false);
        body += new TextDecoder().decode(chunk.value);
      }
      expect(body).not.toMatch(/requestId|jobId|episodeId|private/);
    };
    await next(); // Initial invalidation is not evidence of a worker change.
    return next;
  }
  const clock = videoClock(db);
  const ports = videoProviders({ movie: movie.services, tv: tv.services, entry: () => repo.tv.entries()[0]! });
  const tick = operationDispatcher({ ...f.context, movieServices: movie.services, tvServices: tv.services,
    downloadNetworkAvailable: async () => true, onAcquisitionChange: () => events.notify() });
  async function run(media: "movie" | "tv", id: number, status: "done" | "waiting" = "done") {
    const runId = "acquisition:" + media + ":" + id;
    for (let turn = 0; turn < 20; turn++) {
      const row = repo.operations.get(runId);
      if (row?.status === status) return;
      clock.advance();
      if (!await tick()) break;
    }
    expect(repo.operations.get(runId)).toMatchObject({ id: runId, kind: "acquisition", status });
  }
  const selections = () => db.query("SELECT item_id,version_id,status FROM lifecycle_publications ORDER BY item_id,status").values();
  const activity = () => rpc("adminWeb.ops", { includeJobs: true }, "admin");
  return { db, repo, movie, tv, one, two, rpc, send, subscribe, tick, run, selections, activity,
    async [Symbol.asyncDispose]() { ports[Symbol.dispose](); clock[Symbol.dispose](); abort.abort(); events.close(); await f[Symbol.asyncDispose](); } };
}
export type VideoFixture = Awaited<ReturnType<typeof videoFixture>>;

export async function tvPages(f: VideoFixture, user: string, requestId: number, expected: Map<number, string>) {
  const states = [...expected].map(([id, state]) => ({ id, state }));
  const ready = states.filter(e => e.state === "ready").map(e => e.id);
  const { request } = await f.rpc("tv.myRequest", { requestId }, user);
  const { entryId } = request;
  const show = await f.rpc("catalog.tvEntry", { entryId }, user);
  const admin = await f.rpc("tv.get", { requestId }, "admin");
  const card = (await f.rpc("tv.requestCards", {}, user)).requests;
  const list = (await f.rpc("tv.myRequests", {}, user)).requests;
  expect(card).toMatchObject([{ requestId, requestedEpisodes: states.length, availableEpisodes: ready.length, episodeStates: states }]);
  expect(list.map(r => r.requestId)).toEqual([requestId]);
  for (const r of [request, admin, list[0]!]) {
    expect(states).toEqual(r.progress.episodeStates);
    expect(r.availableEpisodes).toBe(ready.length);
    expect(r.requestedEpisodes).toBe(states.length);
  }
  expect(show.requests.map(r => r.id)).toEqual([requestId]);
  expect(states).toEqual(show.progress.episodeStates);
  for (const progress of [request.progress, show.progress])
    expect(progress.seasons.flatMap(s => s.episodes.filter(e => e.status === "ready").map(e => e.id))).toEqual(ready);
  const recent = await f.rpc("catalog.recent", {}, user);
  expect(recent.episodes.map(e => e.episodeId)).toEqual(ready);
  expect(recent.tv.map(e => e.entryId)).toEqual(ready.length ? [entryId] : []);
  const library = await f.rpc("catalog.available", {}, user);
  expect(library.tv.map(e => [e.entryId, e.availableEpisodes])).toEqual(ready.length ? [[entryId, ready.length]] : []);
  const details = await f.rpc("tv.details", { tmdbId: 70 }, user);
  expect(details.seasons.map(s => [s.number, s.available])).toEqual(show.progress.seasons.map(s => [s.seasonNumber, s.available]));
  return { request, show };
}

export async function hdAndPending4k(f: VideoFixture) {
  f.movie.addOffer("original-hd", 1920);
  const { request: hd } = await f.rpc("movies.request", { ...film, version: { resolution: 1080 } });
  await f.run("movie", hd.acquisition!.id);
  const { request: uhd } = await f.rpc("movies.request", { ...film, version: { resolution: 2160 } });
  expect(uhd.targetId).not.toBe(hd.targetId);
  expect(uhd).toMatchObject({ state: "queued", available: false, quality: null });
  return { hd, uhd };
}

export async function moviePages(f: VideoFixture, { hd, uhd }: Awaited<ReturnType<typeof hdAndPending4k>>, verified: boolean) {
  const copies = [{ width: 1920, height: 1080 }];
  if (verified) copies.push({ width: 3840, height: 2160 });
  const recent = await f.rpc("catalog.recent");
  const library = await f.rpc("catalog.available");
  const detail = await f.rpc("movies.get", film);
  const requests = await f.rpc("requests.list");
  for (const rows of [recent.movies, library.movies]) {
    expect(rows.map(({ tmdbId, availableCopies }) => ({ tmdbId, availableCopies }))).toEqual([{ ...film, availableCopies: copies }]);
  }
  expect(detail.availableCopies).toEqual(copies);
  expect(detail.availableInLibrary).toBe(true);
  const own = await Promise.all([hd, uhd].map(async r => (await f.rpc("requests.get", { requestId: r.id })).request));
  for (const rows of [detail.requests, requests.requests, own]) {
    expect(rows.find(r => r.id === hd.id)).toMatchObject({ targetId: hd.targetId, state: "available", available: true,
      versionLabel: expect.stringContaining("1080p"), quality: { eligibility: "eligible" } });
    expect(rows.find(r => r.id === uhd.id)).toMatchObject({ targetId: uhd.targetId, available: verified,
      versionLabel: expect.stringContaining("4K"), quality: verified ? { eligibility: "eligible" } : null });
  }
  expect(await f.rpc("movies.get", film, "two")).toMatchObject({ requests: [], availableCopies: copies });
  const ops = await f.activity();
  expect(ops.diagnostics.warnings).toEqual([]);
  return { ops, pending: own[1]! };
}
