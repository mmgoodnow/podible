import { defaultSettings } from "@podible/application/settings";
import { Database } from "bun:sqlite";
import { expect, spyOn } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import { ApplicationError } from "../../src/application/error";
import { createSessionToken, hashSessionToken, SESSION_COOKIE_NAME } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores, type TestStores } from "../fixtures/stores";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import surface from "./application-surface.json";

const origin = "https://podible.test";
const redirectUri = "kindling://auth/podible";
type Role = "public" | "user" | "admin";
type Input = Record<string, unknown>;
export type WireCall = {
  protocol: "rpc" | "trpc";
  name: string;
  type: "query" | "mutation" | "subscription";
  auth: Role;
  input: Input | undefined;
};

// These are wire samples, not output from the schemas under test. No implicit
// empty input: adding even a parameterless procedure requires an explicit case.
function wireCalls(bookId: number, root: string, code: string): WireCall[] {
  const id = "3c81c3e0-792c-48eb-b062-46da06d2e0df";
  const revision = "a".repeat(64);
  const book = { bookId };
  const audio = { bookId, mediaType: "audio" };
  const path = join(root, "sample.m4b");
  const release = { provider: "fixture", title: "Sample", mediaType: "audio", url: "https://fixture.invalid/sample?key=private-download" };
  const manifestation = { label: "Narrated", editionNote: null };
  const request = { requestId: 17 };
  const movie = { tmdbId: 42 };
  const target = { namespace: "movie-target", id: "17" };
  const season = { targetId: 17, seasonNumber: 2 };
  const reuse = { operationId: id, scope: { media: "movie", targetId: 17 }, releaseId: 12 };
  const inputs: Record<string, Input | undefined> = {
    "acquisition.changes": undefined,
    "acquisition.transfer": { media: "book", id: bookId },
    "adminWeb.advanceMigrationRehearsal": { id, action: "stage" },
    "adminWeb.confirmImport": { id: revision, evidence: "b".repeat(64), item: "sample" },
    "adminWeb.importInventory": { directory: root, transmission: false },
    "adminWeb.importReview": {},
    "adminWeb.migrationPlan": { sources: ["radarr"] },
    "adminWeb.migrationPreview": { source: "radarr" },
    "adminWeb.migrationRehearsal": {},
    "adminWeb.ops": {},
    "adminWeb.plexServers": {},
    "adminWeb.prepareMigrationRehearsal": { source: "radarr", sourceId: 17, catalogId: 42, sourceRoot: root },
    "adminWeb.refresh": {},
    "adminWeb.retryCopyDispatch": { id: "dispatch-selected-copies:" + revision },
    "adminWeb.selectPlexServer": { machineId: "test-server" },
    "adminWeb.users": {},
    "agent.import.plan": { path, mediaType: "audio" },
    "agent.search.plan": { query: "Sample", media: "audio", rejectedUrls: [release.url] },
    "auth.beginAppLogin": { redirectUri },
    "auth.exchange": { code },
    "auth.logout": {},
    "auth.me": {},
    "book.activity": book,
    "book.audioEditionRequests": book,
    "book.chapters": { bookId, manifestationId: 12 },
    "book.diagnostics": book,
    "book.editions": book,
    "book.requestAudioEdition": { bookId, edition: "narrated" },
    "catalog.available": {},
    "catalog.backdrop": { kind: "movie", ...movie },
    "catalog.discovery": {},
    "catalog.recent": {},
    "catalog.tvEntry": { entryId: 17 },
    "crossSeed.backfillLatest": {},
    "crossSeed.backfillStatus": { requestId: id },
    "crossSeed.cancelBackfill": { requestId: id },
    "crossSeed.create": reuse,
    "crossSeed.preview": reuse,
    "crossSeed.reportNuked": { reportId: id, sourceTorrentId: 17, reason: "Bad audio" },
    "crossSeed.startBackfill": { requestId: id },
    "crossSeed.status": {},
    "downloads.get": { jobId: 17 },
    "downloads.list": {},
    "downloads.retry": { jobId: 17 },
    help: {},
    "import.inspect": { path },
    "import.manual": { ...audio, path },
    "import.reconcile": {},
    "indexerFeeds.releases": {},
    "indexerFeeds.status": {},
    "indexerFeeds.sync": {},
    "issues.create": { subject: { media: "movie", ...movie }, category: "playback", description: "No audio" },
    "issues.diagnose": { reportId: 17 },
    "issues.inbox": {},
    "issues.listMine": {},
    "items.request": { family: "movie", catalogId: "42" },
    "items.reuse": { requestId: id },
    "items.upgrade": { requestId: id },
    "items.withdraw": { requestId: id },
    "jobs.get": { jobId: 17 },
    "jobs.list": {},
    "jobs.retry": { jobId: 17 },
    "library.acquire": { bookId, media: ["audio"], forceAgent: false, rejectedUrls: [release.url] },
    "library.author": { authorName: "Reader" },
    "library.bootstrap": {},
    "library.create": { openLibraryKey: "/works/OL42W" },
    "library.createManifestationFromSearch": { ...audio, searchId: id, indexes: [0], manifestation },
    "library.delete": book,
    "library.get": book,
    "library.inProgress": {},
    "library.list": { limit: 7 },
    "library.refresh": {},
    "library.rehydrate": {},
    "library.reportImportIssue": audio,
    "library.requestTranscription": book,
    "library.searchReleases": audio,
    "library.series": { seriesName: "Sample" },
    "library.transcriptStatus": book,
    "library.withdraw": book,
    "movieDualWrite.backfill": { backfillRequestIds: [17] },
    "movieDualWrite.list": {},
    "movieDualWrite.status": {},
    "movieDualWrite.sync": {},
    "movieShadow.get": { caseId: 17 },
    "movieShadow.list": {},
    "movieShadow.retry": { caseId: 17 },
    "movieShadow.review": { caseId: 17, verdict: "uncertain", notes: "Review audio" },
    "movieShadow.status": {},
    "movieShadow.sync": {},
    "movies.get": movie,
    "movies.pageExtras": movie,
    "movies.request": movie,
    "movies.search": { query: "Sample" },
    "movies.status": {},
    "notifications.setWatch": { kind: "movie", ...movie, enabled: true },
    "notifications.watchStatus": { kind: "movie", ...movie },
    "openlibrary.covers": book,
    "openlibrary.search": { q: "Sample" },
    "openlibrary.setCover": { bookId, coverId: 12 },
    "recovery.inventory": { namespace: "movie-target" },
    "recovery.operation": { operationId: id },
    "recovery.preview": { targets: [target] },
    "recovery.recover": { operationId: id, targets: [{ key: target, expectedRevision: revision, action: "repair-view" }] },
    "releases.list": book,
    "requests.checkUpgrade": request,
    "requests.get": request,
    "requests.list": {},
    "requests.retry": request,
    "requests.searchReleases": request,
    "requests.selectRelease": { ...request, searchId: id, resultIndex: 0 },
    "requests.withdraw": request,
    "retention.audit": target,
    "retention.evict": { targetId: 17, expectedRevision: 1, reason: "Watched" },
    "retention.preview": {},
    "retention.status": {},
    "search.run": { query: "Sample", media: "audio" },
    "settings.get": {},
    "settings.indexers": {},
    "settings.update": { settings: defaultSettings({ storageRoot: root, feed: { title: "Updated" },
      agents: { apiKey: "replacement-private-key" } }) },
    "snatch.create": { bookId, ...release },
    "snatch.createGroup": { ...audio, manifestation, releases: [{ ...release, sizeBytes: 128, guid: id,
      infoHash: "c".repeat(40), seeders: 1, leechers: 0, raw: {} }] },
    "stewardship.collect": { operationId: id },
    "stewardship.status": {},
    "system.health": {},
    "system.server": {},
    "torrentRetirement.get": { operationId: id },
    "torrentRetirement.preview": {},
    "transferMetrics.library": {},
    "transferMetrics.published": {},
    "transferMetrics.status": {},
    "tv.backfill": { backfillRequestIds: [17] },
    "tv.details": movie,
    "tv.get": request,
    "tv.list": {},
    "tv.myRequest": request,
    "tv.myRequests": {},
    "tv.request": { ...movie, seasonNumbers: [2] },
    "tv.requestCards": {},
    "tv.retry": request,
    "tv.retryMyRequest": request,
    "tv.search": { query: "Sample" },
    "tv.status": {},
    "tv.sync": {},
    "tv.withdraw": request,
    "tvRetention.audit": season,
    "tvRetention.evict": { ...season, expectedRevision: revision, operationId: id, reason: "Watched" },
    "tvRetention.preview": { seasons: [season] },
    "tvShadow.get": { caseId: 17 },
    "tvShadow.list": {},
    "tvShadow.retry": { caseId: 17 },
    "tvShadow.status": {},
    "tvShadow.sync": {},
  };
  // Native clients can use scalar/string coercions; the web inputs are narrower.
  const native: Record<string, Input> = {
    "library.list": { limit: "7" },
    "library.acquire": { bookId: String(bookId), media: "audio", forceAgent: "false", rejectedUrls: [release.url] },
    "library.reportImportIssue": { ...audio, bookId: String(bookId) },
    "import.manual": { ...audio, bookId: String(bookId), path },
  };
  const roles = new Map<string, Role>([
    ["book.activity", "user"], ["book.audioEditionRequests", "user"], ["book.chapters", "user"],
    ["book.diagnostics", "admin"], ["book.editions", "user"], ["book.requestAudioEdition", "user"],
    ["acquisition.changes", "user"], ["acquisition.transfer", "user"],
  ]);
  const calls: WireCall[] = [];
  for (const [group, names] of Object.entries(surface.rpc)) {
    const [auth, access] = group.split(" ") as [Role, string];
    for (const name of names) {
      roles.set(name, auth);
      calls.push({ protocol: "rpc", name, type: access === "write" ? "mutation" : "query",
        auth, input: native[name] ?? inputs[name] });
    }
  }
  for (const type of ["query", "mutation", "subscription"] as const) {
    for (const name of surface.trpc[type]) {
      const auth = roles.get(name);
      if (!auth) throw new Error("Missing tRPC role: " + name);
      calls.push({ protocol: "trpc", name, type, auth, input: inputs[name] });
    }
  }
  expect(Object.keys(inputs).sort()).toEqual([...new Set(calls.map(c => c.name))].sort());
  return calls;
}

function identity(repo: TestStores, username: string, isAdmin: boolean) {
  const user = repo.identity.upsertUser({
    provider: "local", providerUserId: username, username, displayName: username, isAdmin,
  });
  const browser = createSessionToken();
  const app = createSessionToken();
  repo.identity.createSession(user.id, hashSessionToken(browser), null, "browser");
  repo.identity.createSession(user.id, hashSessionToken(app), null, "app");
  return { ...user, cookie: SESSION_COOKIE_NAME + "=" + browser, authorization: "Bearer " + app };
}

function rpcRequest(name: string, params: Input, headers: Record<string, string> = {}) {
  return new Request(origin + "/rpc", {
    method: "POST", headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ jsonrpc: "2.0", id: name, method: name, params }),
  });
}

function trpcRequest(name: string, input: Input | undefined, post: boolean, headers: Record<string, string> = {}, signal?: AbortSignal) {
  const url = new URL("/api/trpc/" + name, origin);
  if (!post && input !== undefined) url.searchParams.set("input", JSON.stringify(input));
  return new Request(url.href, post
    ? { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(input) }
    : { headers, signal });
}

export type ApplicationWire = ReturnType<typeof applicationWire>;

/** Use a fresh `using wire = applicationWire()` for each test. */
export function applicationWire(dependencies?: Parameters<typeof createPodibleFetchHandler>[3]) {
  const root = mkdtempSync(join(tmpdir(), "application-wire-"));
  const file = join(root, "wire.sqlite");
  const db = openDatabase(file);
  function close() {
    db.close();
    rmSync(root, { recursive: true, force: true });
  }
  try {
    const repo = testStores(db);
    repo.settings.updateSettings(defaultSettings({ storageRoot: root, auth: { appRedirectURIs: [redirectUri] },
      agents: { apiKey: "stored-private-key" } }));
    const user = identity(repo, "reader", false);
    const admin = identity(repo, "librarian", true);
    const { id: bookId } = repo.catalog.createBook({ title: "Sample", author: "Reader", addedByUserId: user.id });
    const code = createSessionToken();
    const expiresAt = new Date(Date.now() + 300_000).toISOString();
    const attempt = repo.identity.createAppLoginAttempt({ id: "fixture", redirectUri, state: "fixture", expiresAt });
    repo.identity.createAuthCode({ codeHash: hashSessionToken(code), userId: user.id, attemptId: attempt.id, expiresAt });
    const startTime = Date.now();
    const fetch = createPodibleFetchHandler(repo.db, startTime, null, dependencies);
    const calls = wireCalls(bookId, root, code);
    function request(call: WireCall, signal?: AbortSignal) {
      const actor = call.auth === "public" ? null : call.auth === "user" ? user : admin;
      if (call.protocol === "rpc") {
        return rpcRequest(call.name, call.input!, actor ? { authorization: actor.authorization } : {});
      }
      return trpcRequest(call.name, call.input, call.type === "mutation", {
        origin, ...(actor && { cookie: actor.cookie }),
      }, signal);
    }
    return { repo, db, file, root, user, admin, bookId, calls, request, fetch, startTime, origin, [Symbol.dispose]: close };
  } catch (error) {
    close();
    throw error;
  }
}

async function subscription(wire: ApplicationWire, call: WireCall) {
  const stop = new AbortController();
  const timer = setTimeout(() => stop.abort(), 2000);
  try {
    const response = await wire.fetch(wire.request(call, stop.signal));
    expect(response.status, call.name).toBe(200);
    expect(response.headers.get("content-type")).toStartWith("text/event-stream");
    expect(response.headers.get("cache-control")).toBe("no-store, no-transform");
    const reader = response.body!.getReader();
    try {
      const decoder = new TextDecoder();
      let buffer = "";
      while (!stop.signal.aborted) {
        const chunk = await reader.read();
        if (chunk.done) break;
        buffer += decoder.decode(chunk.value, { stream: true });
        // The tRPC "connected" control frame precedes the actual operation.
        const frames = buffer.split(/\r?\n\r?\n/);
        buffer = frames.pop()!;
        for (const frame of frames) {
          if (frame.includes("event: connected")) continue;
          const data = frame.match(/^data: (.+)$/m);
          if (!data) continue;
          expect(JSON.parse(data[1]), call.name).toEqual(
            call.name === "acquisition.changes" ? { type: "change" } : { sample: null },
          );
          return;
        }
      }
      throw new Error(call.name + ": missing initial data event");
    } finally {
      stop.abort();
      await reader.cancel();
    }
  } finally {
    clearTimeout(timer);
    stop.abort();
  }
}

export type Visit = { name: string; operation: object; userId: number | null; input: unknown };
export type InspectInvocation = (call: WireCall, visit: Visit, dependencies: unknown) => void;

// Exercise the real call site (including its receiver and argument list).
export async function observeInvocation<T>(
  call: WireCall, send: () => Promise<T>, mode: "stop" | "run", inspect?: InspectInvocation,
) {
  const invoke = rpcInvoker.invoke;
  const visits: Visit[] = [];
  const failures: unknown[] = [];
  using probe = spyOn(rpcInvoker, "invoke").mockImplementation((name, operation, dependencies, input, userId) =>
    invoke(name, function (this: unknown, ...args) {
      const visit = { name, operation, userId, input: args[1] };
      visits.push(visit);
      try {
        expect(this === undefined, name + " received a context receiver").toBe(true);
        expect(args.length, name).toBe(2);
        inspect?.(call, visit, args[0]);
      } catch (error) {
        // The server translates exceptions to wire errors. Surface them to Bun too.
        failures.push(error);
        throw error;
      }
      if (mode === "run") return operation(...args);
      throw new ApplicationError(-32000, "Stopped at the application boundary");
    }, dependencies, input, userId),
  );
  try {
    return { result: await send(), visits };
  } finally {
    if (failures.length) throw failures[0];
  }
}

export async function traceApplicationWire(wire: ApplicationWire, inspect?: InspectInvocation) {
  const routes = new Set<string>();
  await driveApplicationWire(wire, async (call, send) => {
    const { visits } = await observeInvocation(call, send, call.type === "subscription" ? "run" : "stop", inspect);
    routes.add(call.protocol + " " + call.name);
    return visits;
  });
  expect(routes.size).toBe(144 + 129);
}

// The caller owns the actual dispatch probe. Record *after* parsing and
// authorization, stopping ordinary calls before invocation. Let streams run.
// Never infer a visit from a transport status or a particular error message.
export async function driveApplicationWire(
  wire: ApplicationWire,
  probe: (call: WireCall, send: () => Promise<void>) => Promise<readonly Visit[]>,
) {
  const native = new Map<string, Visit>();
  using observer = new Database(wire.file, { readonly: true });
  const version = observer.query("PRAGMA data_version");
  const before = version.get();
  for (const call of wire.calls) {
    const label = call.protocol + " " + call.name;
    let issued = 0;
    const visits = await probe(call, async () => {
      if (++issued !== 1) throw new Error("Repeated request: " + label);
      if (call.type === "subscription") return subscription(wire, call);
      const response = await wire.fetch(wire.request(call));
      await response.text();
    });
    expect(issued, label).toBe(1);
    expect(visits, label).toHaveLength(1);
    const [visit] = visits;
    expect(visit.name, label).toBe(call.name);
    expect(typeof visit.operation, label).toBe("function");
    expect(visit.userId, label).toBe(call.auth === "public" ? null : wire[call.auth].id);
    if (call.type !== "subscription") {
      expect(visit.input, label).toBeDefined();
      if (call.protocol === "rpc") native.set(call.name, { ...visit });
      const equivalent = native.get(call.name);
      if (call.protocol === "trpc" && equivalent) {
        expect(visit.operation, label).toBe(equivalent.operation);
        expect(visit.input, label).toEqual(equivalent.input);
      }
    }
    expect(version.get(), label + " committed a change").toEqual(before);
  }
}

async function json(wire: ApplicationWire, request: Request, status = 200): Promise<unknown> {
  const response = await wire.fetch(request);
  expect(response.status, request.url).toBe(status);
  expect(response.headers.get("cache-control")).toBe("no-store");
  expect(response.headers.get("content-type")).toStartWith("application/json");
  return response.json();
}

const success = (id: string, result: unknown) => ({ jsonrpc: "2.0", id, result });
const failure = (id: string | null, code: number, message: unknown, data?: unknown) => ({
  jsonrpc: "2.0", id, error: { code, message, ...(data !== undefined && { data }) },
});

/** Run without interception. The browser identity and app code are independent of the sweep. */
export async function replayKindling(wire: ApplicationWire) {
  const { user } = wire;
  const profile = { id: user.id, provider: "local", username: user.username, displayName: user.display_name,
    thumbUrl: null, isAdmin: false };
  const rpc = (name: string, input: Input, headers?: Record<string, string>) =>
    json(wire, rpcRequest(name, input, headers));
  const begin = await rpc("auth.beginAppLogin", { redirectUri });
  const token = z.string().min(1);
  const { result: attempt } = z.strictObject({
    jsonrpc: z.literal("2.0"), id: z.literal("auth.beginAppLogin"),
    result: z.strictObject({ state: token, attemptId: token, authorizeUrl: token, expiresAt: z.iso.datetime() }),
  }).parse(begin);
  const path = "/auth/app/" + encodeURIComponent(attempt.attemptId);
  expect(attempt.authorizeUrl).toBe(origin + path);
  expect(Date.parse(attempt.expiresAt)).toBeGreaterThan(Date.now());
  expect(wire.repo.identity.getAppLoginAttempt(attempt.attemptId)).toMatchObject({
    redirect_uri: redirectUri, state: attempt.state, expires_at: attempt.expiresAt,
  });
  const headers = { cookie: user.cookie };
  const authorize = await wire.fetch(new Request(attempt.authorizeUrl, { headers }));
  expect(authorize.status).toBe(303);
  expect(authorize.headers.get("location")).toBe(path + "/complete");
  const complete = await wire.fetch(new Request(origin + authorize.headers.get("location"), { headers }));
  expect(complete.status).toBe(302);
  expect(complete.headers.get("cache-control")).toBe("no-store");
  const callback = new URL(complete.headers.get("location")!);
  expect(callback.href.split("?")[0]).toBe(redirectUri);
  expect(callback.searchParams.get("state")).toBe(attempt.state);
  const code = token.parse(callback.searchParams.get("code"));
  using persisted = new Database(wire.file, { readonly: true });
  const codes = persisted.query("SELECT code_hash, user_id FROM auth_codes WHERE attempt_id = ?");
  expect(codes.all(attempt.attemptId)).toEqual([{ code_hash: hashSessionToken(code), user_id: user.id }]);

  const exchange = await rpc("auth.exchange", { code });
  const { result: { accessToken } } = z.object({ result: z.object({ accessToken: token }) }).parse(exchange);
  expect(exchange).toEqual(success("auth.exchange", { accessToken, expiresAt: null, user: profile }));
  expect(codes.all(attempt.attemptId)).toEqual([]);
  expect(wire.repo.identity.getAppLoginAttempt(attempt.attemptId)).toBeNull();
  const session = persisted.query("SELECT user_id, kind, expires_at FROM sessions WHERE token_hash = ?");
  const hash = hashSessionToken(accessToken);
  expect(session.all(hash)).toEqual([{ user_id: user.id, kind: "app", expires_at: null }]);
  const version = persisted.query("PRAGMA data_version");
  const before = version.get();
  expect(await rpc("auth.exchange", { code })).toEqual(
    failure("auth.exchange", -32000, "Auth code is invalid or expired", { error: "not_found" }),
  );
  expect(version.get()).toEqual(before);

  const bearer = { authorization: "Bearer " + accessToken };
  const me = { user: profile, session: { kind: "app", expiresAt: null } };
  expect(await rpc("auth.me", {}, bearer)).toEqual(success("auth.me", me));
  expect(await json(wire, trpcRequest("auth.me", {}, false, bearer))).toEqual({ result: { data: me } });
  expect(await rpc("auth.logout", {}, bearer)).toEqual(success("auth.logout", { ok: true }));
  expect(session.all(hash)).toEqual([]);
  expect(await rpc("auth.me", {}, bearer)).toEqual(failure("auth.me", -32001, "Unauthorized"));
  expect(await json(wire, trpcRequest("auth.me", {}, false, bearer), 401)).toMatchObject({
    error: { code: -32001, data: { code: "UNAUTHORIZED", httpStatus: 401, path: "auth.me" } },
  });
  expect(await rpc("auth.me", {}, headers)).toEqual(success("auth.me", {
    user: profile, session: { kind: "browser", expiresAt: null },
  }));
}

export async function rejectInvalidWire() {
  const name = "library.delete";
  for (const protocol of ["rpc", "trpc"] as const) {
    using wire = applicationWire();
    using invocations = spyOn(rpcInvoker, "invoke");
    const { bookId, admin, user } = wire;
    using persisted = new Database(wire.file, { readonly: true });
    // data_version on a separate connection detects *any* commit, even
    // writes unrelated to the book or the reconciliation queue.
    const version = persisted.query("PRAGMA data_version");
    const before = version.get();
    const books = persisted.query("SELECT id FROM books");
    const jobs = persisted.query("SELECT type FROM jobs");
    const rejected = async (request: Request, status = 200, decisions = 0) => {
      const payload = await json(wire, request, status);
      expect(invocations, request.url).toHaveBeenCalledTimes(decisions);
      expect(version.get(), request.url).toEqual(before);
      expect(books.all()).toEqual([{ id: bookId }]);
      expect(jobs.all()).toEqual([]);
      return payload;
    };
    const headers = { cookie: admin.cookie, origin };
    const other = { ...headers, origin: "https://other.test" };
    const malformed = new Request(origin + (protocol === "rpc" ? "/rpc" : "/api/trpc/" + name), {
      method: "POST", headers: { ...headers, "content-type": "application/json" }, body: "{",
    });
    if (protocol === "rpc") {
      expect(await rejected(malformed)).toEqual(failure(null, -32700, "Parse error"));
      expect(await rejected(rpcRequest(name, { bookId: 0 }, headers))).toEqual(
        failure(name, -32602, expect.any(String), { issues: [{ path: "bookId", message: expect.any(String) }] }),
      );
      expect(await rejected(rpcRequest(name, { bookId }))).toEqual(failure(name, -32001, "Unauthorized"));
      expect(await rejected(rpcRequest(name, { bookId }, { cookie: user.cookie }))).toEqual(failure(name, -32003, "Forbidden"));
      expect(await rejected(rpcRequest(name, { bookId }, other))).toEqual(failure(name, -32003, "Cross-origin mutation rejected"));
      expect(await rejected(new Request(origin + "/rpc/library/delete?bookId=" + bookId, { headers })))
        .toEqual(failure(null, -32601, "Method not found"));
      expect(await rejected(rpcRequest(name, { bookId: bookId + 1 }, headers), 200, 1)).toEqual(
        failure(name, -32000, "Book not found", { error: "not_found", bookId: bookId + 1 }),
      );
    } else {
      const error = async (request: Request, httpStatus: number, code: number, symbol: string, message: unknown) => {
        const payload = await rejected(request, httpStatus, symbol === "NOT_FOUND" ? 1 : 0);
        expect(payload).not.toHaveProperty("result");
        expect(payload).toMatchObject({ error: { message, code, data: { code: symbol, httpStatus, path: name } } });
      };
      await error(malformed, 400, -32600, "BAD_REQUEST", expect.any(String));
      await error(trpcRequest(name, { bookId: 0 }, true, headers), 400, -32600, "BAD_REQUEST", expect.stringContaining("bookId"));
      await error(trpcRequest(name, { bookId }, true), 401, -32001, "UNAUTHORIZED", "Unauthorized");
      await error(trpcRequest(name, { bookId }, true, { cookie: user.cookie }), 403, -32003, "FORBIDDEN", "Forbidden");
      await error(trpcRequest(name, { bookId }, true, other), 403, -32003, "FORBIDDEN", "Cross-origin mutation rejected");
      await error(trpcRequest(name, { bookId }, false, headers), 405, -32005, "METHOD_NOT_SUPPORTED", expect.any(String));
      await error(trpcRequest(name, { bookId: bookId + 1 }, true, headers), 404, -32004, "NOT_FOUND", "Book not found");
    }
    // Positive control: the identical target is deletable and schedules work.
    const result = { deletedBookId: bookId, deletedAssetFileCount: 0, deletedAssetPaths: [],
      deletedTranscriptFileCount: 0, deletedTranscriptPaths: [], deletedCoverPath: null };
    if (protocol === "rpc") {
      expect(await json(wire, rpcRequest(name, { bookId }, headers))).toEqual(success(name, result));
    } else {
      expect(await json(wire, trpcRequest(name, { bookId }, true, headers))).toEqual({ result: { data: result } });
    }
    expect(version.get()).not.toEqual(before);
    expect(invocations).toHaveBeenCalledTimes(2);
    expect(books.all()).toEqual([]);
    expect(jobs.all()).toEqual([{ type: "reconcile" }]);
  }
}
