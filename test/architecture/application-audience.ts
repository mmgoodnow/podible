import { videoProviders } from "../fixtures/video-providers";
import { Database } from "bun:sqlite";
import { expect, spyOn } from "bun:test";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { hashSessionToken, SESSION_COOKIE_NAME } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { AcquisitionEvents } from "../../src/runtime/acquisition-events";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createFixtureMovieServices } from "../fixtures/movie-services";
import { threeVolumes } from "../fixtures/three-volumes";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";

const origin = "https://podible.invalid";
const protocols = ["rpc", "trpc"] as const;
type Protocol = typeof protocols[number];
type Headers = Record<string, string>;
type Fixture = ReturnType<typeof threeVolumes>;

function audience(f: Fixture) {
  const { repo, root, settings } = f;
  const events = new AcquisitionEvents();
  const tv = fixtureServices(root, "transmission:11111111-1111-4111-8111-111111111111", fixtureTvCatalog().entry());
  const movie = createFixtureMovieServices(root);
  const season = tv.addRelease("season-one", ["tvdb:7001"], { stalled: true }).infoHash!;
  const special = tv.addRelease("special", ["tvdb:7000"], { stalled: true }).infoHash!;
  settings.tv.managedRoot = root;
  settings.tv.plexViewPath = join(root, "private-plex");
  settings.movies.tmdbAccessToken = "private-provider-key";
  repo.settings.updateSettings(settings);

  function viewer(username: string, isAdmin = false) {
    const user = repo.identity.upsertUser({ provider: "local", username, displayName: username + " Name",
      providerUserId: username === "Alice" ? f.reader.provider_user_id : "private-" + username, isAdmin });
    const app = "private-app-" + username, web = "private-web-" + username;
    const session = repo.identity.createSession(user.id, hashSessionToken(app), null, "app");
    const browser = repo.identity.createSession(user.id, hashSessionToken(web), null, "browser");
    const profile = { id: user.id, username, displayName: user.display_name, provider: "local", isAdmin, thumbUrl: null };
    return { session, browser, profile, rpc: { authorization: "Bearer " + app }, trpc: { cookie: SESSION_COOKIE_NAME + "=" + web } };
  }
  const alice = viewer("Alice"), bob = viewer("Bob"), admin = viewer("Operator", true);
  const polls: unknown[] = [];
  const provider = {
    async duringPoll() {},
    async call(method: string, args?: Record<string, unknown>) {
      polls.push([method, args?.ids]);
      await provider.duringPoll();
      return { torrents: (args?.ids as string[]).map(hashString => ({
        hashString, downloadDir: join(root, "downloads", tv.downloads.get(hashString)!.location.relativePath),
        labels: ["Podible TV"], status: 4, error: 0, errorString: "private-raw-error",
        sizeWhenDone: 100, leftUntilDone: hashString === season ? 80 : 40, rateDownload: 2,
      })) };
    },
  };
  const serve = createPodibleFetchHandler(f.db, Date.now(), null, {
    acquisitionEvents: events, acquisitionTransmission: { clientId: tv.services.client.id, rpc: provider },
    bookTorrentClient: f.client, movieServices: movie.services, rpcProviders: { tv: fixtureTvCatalog() },
  });

  // Inspect the complete body (including errors and SSE control frames) before
  // selecting a result. Never depend on a client schema to strip extra data.
  const hidden = [root, season, special, ...[alice, bob, admin].flatMap(actor =>
    [actor.session.token_hash, actor.browser.token_hash])];
  function safe(raw: string) {
    expect(raw).not.toMatch(/private-|token_hash|provider_user_id|decision_json|location_json|"stack"|source_path|identity_path/);
    for (const value of hidden) expect(raw).not.toContain(value);
    return raw;
  }

  async function call(protocol: Protocol, headers: Headers, method: string, params = {}, write = false, status = 200) {
    const native = protocol === "rpc";
    const url = new URL(native ? "/rpc" : "/api/trpc/" + method, origin);
    if (!native && !write) url.searchParams.set("input", JSON.stringify(params));
    const res = await serve(new Request(url.href, {
      headers: { ...headers, "content-type": "application/json" },
      ...(native || write ? { method: "POST", body: JSON.stringify(native ? { jsonrpc: "2.0", id: 1, method, params } : params) } : {}),
    }));
    const raw = safe(await res.text());
    if (headers.authorization || status === 401) expect(res.headers.has("set-cookie")).toBe(false);
    expect(res.status, raw).toBe(native ? 200 : status);
    expect(res.headers.get("cache-control")).toBe("no-store");
    const body = JSON.parse(raw);
    if (status !== 200) {
      expect(body).not.toHaveProperty("result");
      expect(raw).not.toMatch(/Alice|Bob|Operator|episodeStates|displayName|downloadDir/);
      const [code, symbol] = status === 400 ? [native ? -32602 : -32600, "BAD_REQUEST"]
        : status === 401 ? [-32001, "UNAUTHORIZED"] : status === 403 ? [-32003, "FORBIDDEN"]
        : [native ? -32000 : -32603, "INTERNAL_SERVER_ERROR"];
      const message = status === 500 ? "The operation could not be completed" : expect.any(String);
      expect(body.error).toEqual(native ? { code, message } : { code, message, data: { httpStatus: status, path: method, code: symbol } });
      return;
    }
    expect(body.error, raw).toBeUndefined();
    return native ? body.result : body.result.data;
  }

  const stop = new AbortController();
  async function stream(headers: Headers, scope?: { media: string; id: number }) {
    const url = new URL("/api/trpc/acquisition." + (scope ? "transfer" : "changes"), origin);
    if (scope) url.searchParams.set("input", JSON.stringify(scope));
    const res = await serve(new Request(url.href, { headers, signal: AbortSignal.any([stop.signal, AbortSignal.timeout(3000)]) }));
    const reader = res.body!.getReader();
    const decoder = new TextDecoder();
    return async (until?: string) => {
      let raw = "";
      while (!until || !raw.includes(until)) {
        const part = await reader.read();
        if (part.done) break;
        raw += decoder.decode(part.value, { stream: true });
      }
      if (until) expect(raw).toContain(until);
      return safe(raw);
    };
  }

  async function requestShow() {
    const first = await call("rpc", alice.rpc, "tv.request", { tmdbId: 70, seasonNumbers: [1] }, true);
    const next = await call("trpc", bob.trpc, "tv.request", { tmdbId: 70, specialEpisodeKeys: ["tvdb:7000"] }, true);
    const { requestId: a, entryId } = first.request;
    const b = next.request.requestId;
    expect(next.request.entryId).toBe(entryId);
    expect(a).not.toBe(b);
    using ports = videoProviders({ tv: tv.services, entry: () => repo.tv.entries()[0]! });
    const tick = operationDispatcher({ db: f.db, getSettings: () => settings, tvServices: tv.services, onLog() {} });
    for (let i = 0; i < 10 && tv.downloads.size < 2; i++) expect(await tick()).toBe(true);
    expect([...tv.downloads.keys()].sort()).toEqual([season, special].sort());
    for (const { location } of tv.downloads.values()) mkdirSync(join(root, "downloads", location.relativePath), { recursive: true });
    return { a, b, scope: { media: "tv", id: entryId } };
  }

  return { alice, bob, admin, call, stream, serve, events, safe, polls, provider, movie, requestShow, season, special,
    [Symbol.dispose]() { stop.abort(); events.close(); } };
}

export async function compareAudiences() {
  using f = threeVolumes();
  using app = audience(f);
  using invoke = spyOn(rpcInvoker, "invoke");
  const { call, alice, bob, admin, stream } = app;
  const { a, b, scope } = await app.requestShow();
  const bookId = f.book.id;
  const edition = f.repo.assets.addManifestation({ bookId, kind: "ebook" });
  const path = join(f.root, "private-source.pdf");
  writeFileSync(path, "%PDF");
  const asset = f.repo.assets.addAsset({ bookId, manifestationId: edition.id, kind: "single", mime: "application/pdf",
    importNote: "private-import", totalSize: 4, files: [{ path, size: 4, start: 0, end: 4, durationMs: 0 }] });

  for (const protocol of protocols) {
    for (const [actor, mine, seasonNumbers] of [[alice, a, [1]], [bob, b, [0]], [admin, null, []]] as const) {
      const headers = actor[protocol];
      const me = { user: actor.profile, session: { kind: protocol === "rpc" ? "app" : "browser", expiresAt: null } };
      expect(await call(protocol, headers, "auth.me")).toEqual(me);
      expect(await call(protocol, headers, "library.bootstrap")).toMatchObject(me);
      expect(await call(protocol, headers, "library.get", { bookId })).toMatchObject({
        requestedByMe: actor === alice, book: { id: bookId, playback: {
          ebook: { assetId: asset.id, downloadUrl: origin + "/ebook/" + asset.id, sizeBytes: 4, mimeType: "application/pdf" },
        } },
      });
      const { requests } = await call(protocol, headers, "tv.myRequests");
      if (mine === null) {
        expect(requests).toEqual([]);
        expect(await call(protocol, headers, "tv.get", { requestId: a })).toMatchObject({
          requestId: a, entryId: scope.id, seasonNumbers: [1], progress: { activeBatches: 1 },
        });
        continue;
      }
      const { request } = await call(protocol, headers, "tv.myRequest", { requestId: mine });
      expect(requests).toEqual([expect.objectContaining({ requestId: mine, seasonNumbers })]);
      expect(request).toMatchObject({ requestId: mine, seasonNumbers, externalRequestId: null, withdrawn: false,
        acquisitions: [{ decision: null, error: null }], progress: { activeBatches: 1 } });
      const [current, ...future] = f.repo.tv.wantedEpisodeIds(mine);
      expect(request.progress.episodeStates).toEqual([
        { id: current, state: "active" }, ...future.map(id => ({ id, state: "upcoming" })),
      ]);
      expect(requests[0].progress.episodeStates).toEqual(request.progress.episodeStates);
      expect(JSON.stringify(request)).not.toMatch(/Alice|Bob|Operator|userId|offerKey|infoHash|clientId|downloadDir/);
      expect(request.events).toContainEqual({ stage: "downloading", message: "TV acquisition: downloading", createdAt: expect.any(String) });
    }
    expect(await call(protocol, admin[protocol], "adminWeb.users")).toEqual({ users: [alice, bob, admin].map(actor => {
      const { thumbUrl, ...profile } = actor.profile;
      return { ...profile, createdAt: expect.any(String), updatedAt: expect.any(String) };
    }) });
    await call(protocol, {}, "auth.me", {}, false, 401);
    await call(protocol, {}, "library.get", { bookId }, false, 401);
    await call(protocol, {}, "tv.myRequest", { requestId: a }, false, 401);
  }
  const index = await app.serve(new Request(origin + "/assets?bookId=" + bookId, { headers: bob.rpc }));
  expect(JSON.parse(app.safe(await index.text()))).toMatchObject({ assets: [{
    id: asset.id, manifestation_id: edition.id, files: [{ size: 4, start: 0, end: 4 }],
  }] });
  for (const [actor, bytes] of [[alice, 20], [bob, 60]] as const) {
    const read = await stream(actor.trpc, scope);
    const raw = await read('data: {"sample"');
    expect(raw.split("\n").filter(line => line.startsWith("data: ") && line.includes("sample"))).toEqual([
      "data: " + JSON.stringify({ sample: { bytesDone: bytes, sizeBytes: 100, bytesPerSecond: 2, etaSeconds: (100 - bytes) / 2 } }),
    ]);
    expect(invoke.mock.calls.some(([name, , , , id]) => name === "acquisition.transfer" && id === actor.profile.id)).toBe(true);
  }
  expect(app.polls).toEqual([["torrent-get", [app.season]], ["torrent-get", [app.special]]]);
}

export async function denyStaleReads() {
  using f = threeVolumes();
  using app = audience(f);
  const { alice, bob, admin, call, stream, movie, events } = app;
  const { a, b, scope } = await app.requestShow();
  using persisted = new Database(join(f.root, "app.sqlite"), { readonly: true });
  const version = persisted.query("PRAGMA data_version");
  const before = version.get();
  const requests = persisted.query("SELECT id, user_id, item_id, withdrawn_at FROM lifecycle_demands WHERE id LIKE 'tv:%' ORDER BY item_id");
  const original = requests.all();
  expect(original).toContainEqual({ id: "tv:" + a, user_id: alice.profile.id, item_id: expect.any(String), withdrawn_at: null });
  expect(original).toContainEqual({ id: "tv:" + b, user_id: bob.profile.id, item_id: expect.any(String), withdrawn_at: null });
  const episodeId = f.repo.tv.wantedEpisodeIds(b)[0]!;
  const lookups: number[] = [];
  const get = movie.services.catalog.get;
  movie.services.catalog.get = async id => {
    lookups.push(id);
    throw Error("private-raw-error " + f.root + "?key=private-provider-key");
  };
  for (const protocol of protocols) {
    await call(protocol, bob[protocol], "adminWeb.users", {}, false, 403);
    await call(protocol, alice[protocol], "tv.get", { requestId: a }, false, 403);
    for (const method of ["tv.myRequest", "tv.withdraw", "tv.retryMyRequest"]) {
      await call(protocol, alice[protocol], method, { requestId: b }, method !== "tv.myRequest", 403);
      await call(protocol, bob[protocol], method, { requestId: a }, method !== "tv.myRequest", 403);
    }
    await call(protocol, alice[protocol], "tv.retryMyRequest", { requestId: a, episodeId }, true, 400);
    await call(protocol, admin[protocol], "tv.myRequest", { requestId: a }, false, 403);
    await call(protocol, {}, "tv.withdraw", { requestId: a }, true, 401);
    await call(protocol, alice[protocol], "movies.get", { tmdbId: 102 }, false, 500);
  }
  for (const [headers, target, code] of [[{}, scope, "UNAUTHORIZED"], [admin.trpc, scope, "FORBIDDEN"],
    [alice.rpc, { media: "tv", id: scope.id + 1 }, "FORBIDDEN"], [bob.trpc, { media: "book", id: f.book.id }, "FORBIDDEN"]] as const) {
    const denied = await (await stream(headers, target))();
    expect(denied).toContain('"code":"' + code + '"');
    expect(denied).not.toMatch(/sample|Alice|Bob|Operator/);
  }
  expect(lookups).toEqual([102, 102]);
  expect(app.polls).toEqual([]);
  expect(requests.all()).toEqual(original);
  expect(version.get()).toEqual(before);

  const mixed = { ...alice.rpc, ...bob.trpc };
  expect(await call("rpc", mixed, "auth.me")).toMatchObject({ user: alice.profile });
  expect(await call("trpc", { ...bob.trpc, authorization: "Bearer private-web-Alice" }, "auth.me"))
    .toMatchObject({ user: alice.profile });
  const left = await stream(mixed), right = await stream(bob.trpc);
  const change = 'data: {"type":"change"}';
  await left(change);
  await right(change);
  // Logout during the actual Transmission read, while the browser cookie
  // for a different viewer and the first viewer's other session stay valid.
  app.provider.duringPoll = async () => {
    await call("rpc", mixed, "auth.logout", {}, true);
    events.notify();
  };
  const transfer = await (await stream(mixed, scope))();
  for (const tail of [transfer, await left()]) {
    expect(tail).toContain("event: return");
    expect(tail).not.toMatch(/sample|serialized-error|"type":"change"/);
  }
  expect(app.polls).toEqual([["torrent-get", [app.season]]]);
  expect(f.repo.identity.getSessionByTokenHash(alice.session.token_hash)).toBeNull();
  expect(await right(change)).toContain(change);
  for (const protocol of protocols) {
    await call(protocol, mixed, "auth.me", {}, false, 401);
    await call(protocol, mixed, "tv.myRequest", { requestId: b }, false, 401);
  }
  expect(await call("trpc", bob.trpc, "tv.myRequests")).toMatchObject({ requests: [{ requestId: b }] });
  expect(await call("trpc", alice.trpc, "tv.myRequests")).toMatchObject({ requests: [{ requestId: a }] });

  // The same token and session id now identify a different account.
  // The old listener must stop; it cannot follow the reassigned row.
  f.db.run("UPDATE sessions SET user_id=? WHERE id=?", [alice.profile.id, bob.browser.id]);
  events.notify();
  const end = await right();
  expect(end).toContain("event: return");
  expect(end).not.toContain(change);
  expect(await call("trpc", bob.trpc, "auth.me")).toMatchObject({ user: alice.profile });
  await call("trpc", bob.trpc, "tv.myRequest", { requestId: b }, false, 403);
  expect(await call("rpc", bob.rpc, "tv.myRequest", { requestId: b })).toMatchObject({ request: { requestId: b } });
  expect(requests.all()).toEqual(original);

  expect(await call("trpc", alice.trpc, "tv.withdraw", { requestId: a }, true))
    .toMatchObject({ request: { requestId: a, withdrawn: true } });
  expect(await (await stream(alice.trpc, scope))()).toContain('"code":"FORBIDDEN"');
  expect(app.polls).toEqual([["torrent-get", [app.season]]]);
  expect(f.repo.tv.requestById(a)?.withdrawn_at).toEqual(expect.any(String));
  expect(f.repo.tv.requestById(b)?.withdrawn_at).toBeNull();
  app.provider.duringPoll = async () => {};
  const remaining = await stream(bob.rpc, scope);
  expect(await remaining('data: {"sample"')).toContain('"bytesDone":60');
  expect(app.polls).toEqual([["torrent-get", [app.season]], ["torrent-get", [app.special]]]);

  movie.services.catalog.get = async id => {
    await call("rpc", bob.rpc, "auth.logout", {}, true);
    return get(id);
  };
  await call("trpc", bob.rpc, "movies.get", { tmdbId: 102 }, false, 401);
  expect(f.repo.identity.getSessionByTokenHash(bob.session.token_hash)).toBeNull();
}
