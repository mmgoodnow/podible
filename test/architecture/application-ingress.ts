import { registerVideo } from "../fixtures/video-state";
import { operationRow } from "../fixtures/operation-row";
import { forMovieAdmission } from "../fixtures/inputs";
import { expect, spyOn, type Mock } from "bun:test";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { acquisitionStreams } from "../../src/application/acquisition-streams";
import * as refresh from "../../src/application/library-refresh";
import * as periodic from "../../src/application/periodic";
import * as plex from "../../src/application/plex-selection";
import * as releases from "../../src/application/release-intake";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { readAutobrrConfig } from "../../src/media/autobrr";
import { queueMovieAcquisition } from "../../src/movies/service";
import { testStores } from "../fixtures/stores";
import { AcquisitionEvents, acquisitionEventsPath, acquisitionTransferPath } from "../../src/runtime/acquisition-events";
import { runWorker } from "../../src/worker";
import { fixtureMovie } from "../fixtures/movie-services";

const origin = "http://podible.invalid";
const hook = readAutobrrConfig({
  AUTOBRR_URL: "https://autobrr.invalid", AUTOBRR_API_KEY: "fixture-key",
  AUTOBRR_PODIBLE_URL: origin, AUTOBRR_DOWNLOAD_ORIGINS: "https://tracker.invalid",
})!;
const download = "https://tracker.invalid/releases/7";
const admin = "podible_session=owner";
const viewer = "podible_session=viewer";
const forms = ["/activity/refresh", "/admin/refresh"];

async function fixture(root: string, db: ReturnType<typeof openDatabase>) {
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.libraryRoot = join(root, "books");
  settings.movies.managedRoot = join(root, "movies");
  settings.auth.plex.ownerToken = "fixture-owner-token";
  const directory = join(settings.movies.managedRoot, "downloads", "film");
  await mkdir(settings.libraryRoot);
  await mkdir(directory, { recursive: true });
  repo.settings.updateSettings(settings);
  function session(name: string, isAdmin: boolean) {
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: name, username: name, isAdmin });
    return repo.identity.createSession(user.id, hashSessionToken(name));
  }
  const owner = session("owner", true);
  session("viewer", false);
  const events = new AcquisitionEvents();
  const abort = new AbortController();
  const clientId = "transmission:11111111-1111-4111-8111-111111111111", hash = "a".repeat(40);
  const reads: unknown[] = [];
  const transmission = {
    onRead() {},
    async call(method: string, args?: Record<string, unknown>) {
      reads.push([method, args?.ids]);
      transmission.onRead();
      return { torrents: [{ hashString: hash, labels: ["Podible Movies"], downloadDir: directory, status: 4,
        leftUntilDone: 60, sizeWhenDone: 100, rateDownload: 2, error: 0, errorString: "" }] };
    },
  };
  const serve = createPodibleFetchHandler(repo.db, Date.now(), null, {
    autobrr: hook, acquisitionEvents: events, acquisitionTransmission: { clientId, rpc: transmission },
  });
  const post = (path: string, cookie = admin, headers = {}, body?: string) =>
    serve(new Request(origin + path, { method: "POST", headers: { cookie, ...headers }, body }));
  const rpc = async (method: string, params = {}) => {
    const response = await post("/rpc", admin, { "Content-Type": "application/json" },
      JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }));
    expect(response.status).toBe(200);
    return response.json();
  };
  function deliver(authorization: string, url = download) {
    return serve(new Request(hook.callbackUrl, {
      method: "POST", headers: { authorization, "Content-Type": "application/json" },
      body: JSON.stringify({ event: "release.new", data: { indexer: { name: "Fixture" },
        release: { protocol: "torrent", name: "Example.2025", type: "movie", download_url: url } } }),
    }));
  }
  function bindTransfer() {
    const request = repo.movies.request(owner.user_id, fixtureMovie, settings.movies.qualityPolicy);
    const batch = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
    registerVideo(repo.movies, batch.id, { clientId, nativeId: hash }, { rootId: "movies", relativePath: "film" }, "selected");
    repo.movies.event(request.targetId, batch.id, "fixture:download", "downloading", "Fixture");
    return acquisitionTransferPath + "?" + new URLSearchParams({ input: JSON.stringify({ media: "movie", id: request.requestId }) });
  }
  const stream = (path: string, cookie = admin) =>
    serve(new Request(origin + path, { signal: abort.signal, headers: { cookie } }));
  return { db, repo, post, rpc, deliver, bindTransfer, stream, events, owner, reads, transmission, hash, signal: abort.signal,
    close() { abort.abort(); events.close(); } };
}

type Fixture = Awaited<ReturnType<typeof fixture>>;

async function withServer(run: (f: Fixture, calls: string[]) => Promise<void>) {
  const root = await realpath(await mkdtemp(join(tmpdir(), "podible-ingress-")));
  const calls: string[] = [];
  using network = spyOn(globalThis, "fetch").mockImplementation((async input => {
    const url = new URL(String(input));
    calls.push(url.origin + url.pathname);
    if (url.origin !== "https://plex.tv" || url.pathname !== "/api/resources") throw Error("Unexpected provider");
    return new Response(`<MediaContainer>
      <Device name="First" product="Plex Media Server" clientIdentifier="first" owned="1" provides="server"/>
      <Device name="Second" product="Plex Media Server" clientIdentifier="second" owned="1" provides="server"/>
    </MediaContainer>`, { headers: { "Content-Type": "application/xml" } });
  }) as typeof fetch);
  try {
    using db = openDatabase(join(root, "http.sqlite"));
    const f = await fixture(root, db);
    const timer = setTimeout(() => f.close(), 3500);
    try {
      await run(f, calls);
      expect(f.signal.aborted).toBe(false);
    } finally { clearTimeout(timer); f.close(); }
  } finally { await rm(root, { recursive: true, force: true }); }
}

async function read(reader: Pick<ReadableStreamDefaultReader<Uint8Array>, "read">, until?: string) {
  const decoder = new TextDecoder();
  let body = "";
  while (!until || !body.includes(until)) {
    const part = await reader.read();
    if (part.done) break;
    body += decoder.decode(part.value, { stream: true });
  }
  if (until) expect(body).toContain(until);
  return body;
}

async function traceActions({ repo, post, rpc, deliver }: Fixture, calls: string[],
  refreshes: Mock<typeof refresh.refreshLibrary>, selections: Mock<typeof plex.selectPlexServer>,
  receipts: Mock<typeof releases.receiveRelease>) {
  for (const form of forms) {
    const response = await post(form);
    expect(response.status).toBe(303);
    const [job] = repo.jobs.listJobsByType("full_library_refresh");
    expect(decodeURIComponent(response.headers.get("location")!)).toBe("/ops?notice=Queued library refresh job " + job.id + ".");
  }
  const [job] = repo.jobs.listJobsByType("full_library_refresh");
  const jobId = job.id;
  expect(job.max_attempts).toBe(2);
  expect(await rpc("library.refresh")).toEqual({ jsonrpc: "2.0", id: 1, result: { jobId } });
  expect(await rpc("adminWeb.refresh")).toMatchObject({ result: { jobId, shared: true } });
  const web = await post("/api/trpc/adminWeb.refresh", admin, { "Content-Type": "application/json" }, "{}");
  expect(await web.json()).toEqual({ result: { data: { jobId, shared: true } } });
  expect(refreshes.mock.results.map(result => result.value)).toEqual([false, true, true, true, true].map(shared => ({ jobId, shared })));
  expect(repo.jobs.listJobsByType("full_library_refresh")).toHaveLength(1);

  expect(await rpc("adminWeb.selectPlexServer", { machineId: "first" })).toMatchObject({ result: { selectedMachineId: "first" } });
  expect(repo.settings.ensureSettings().auth.plex.machineId).toBe("first");
  const select = await post("/admin/plex/select", admin, { "Content-Type": "application/x-www-form-urlencoded" }, "machineId=second");
  expect(select.status).toBe(303);
  expect(select.headers.get("location")).toContain("plex_notice=");
  expect(selections.mock.calls.map(([, id]) => id)).toEqual(["first", "second"]);
  expect(repo.settings.ensureSettings().auth.plex.machineId).toBe("second");

  for (let i = 0; i < 2; i++) expect((await deliver(hook.authorization)).status).toBe(204);
  expect(receipts).toHaveBeenCalledTimes(2);
  const matches = repo.jobs.listJobsByType("movie_feed_match");
  expect(matches).toHaveLength(1);
  const { releaseIds } = JSON.parse(matches[0]!.payload_json!);
  expect(repo.releaseInbox.entries(releaseIds)).toMatchObject([{ result: { provider: "Fixture", url: download } }]);
  const deadline = performance.now() + 1800;
  await runWorker({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {},
    shouldStop: () => performance.now() > deadline || [jobId, matches[0]!.id].every(id => repo.jobs.getJobStatus(id) === "succeeded") });
  expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
  expect(repo.jobs.getJobStatus(matches[0]!.id)).toBe("succeeded");
  const renewed = await rpc("adminWeb.refresh");
  const [next] = repo.jobs.listJobsByType("full_library_refresh");
  expect(next.id).not.toBe(jobId);
  expect(renewed).toMatchObject({ result: { jobId: next.id, shared: false } });
  expect(refreshes).toHaveBeenCalledTimes(6);
  expect(calls).toEqual(["https://plex.tv/api/resources"]);
}

export async function traceIngress() {
  // The registry retains operation references when the server is constructed.
  using refreshes = spyOn(refresh, "refreshLibrary");
  using selections = spyOn(plex, "selectPlexServer");
  using receipts = spyOn(releases, "receiveRelease");
  using changes = spyOn(acquisitionStreams, "changes");
  using transfer = spyOn(acquisitionStreams, "transfer");
  await withServer(async (f, calls) => {
    await traceActions(f, calls, refreshes, selections, receipts);
    const response = await f.stream(acquisitionEventsPath);
    expect(response.headers.get("Content-Type")).toStartWith("text/event-stream");
    const reader = response.body!.getReader();
    await read(reader, 'data: {"type":"change"}');
    f.events.notify();
    await read(reader, 'data: {"type":"change"}');
    const path = f.bindTransfer();
    for (const samples of await Promise.all([f.stream(path), f.stream(path)])) {
      expect(samples.headers.get("Content-Type")).toStartWith("text/event-stream");
      await read(samples.body!.getReader(), 'data: {"sample":{"bytesDone":40,"sizeBytes":100,"bytesPerSecond":2,"etaSeconds":30}}');
    }
    expect(f.reads).toEqual([["torrent-get", [f.hash]]]);
    expect(changes).toHaveBeenCalledTimes(1);
    expect(transfer).toHaveBeenCalledTimes(2);
  });
  await scheduled(false);
}

export async function rejectIngress() {
  await withServer(async (f, calls) => {
    for (const form of forms) {
      expect((await f.post(form, viewer)).status).toBe(403);
      expect((await f.post(form, admin, { origin: "https://wrong.invalid" })).status).toBe(403);
    }
    expect((await f.deliver("Bearer " + hook.apiKey)).status).toBe(401);
    expect((await f.deliver(hook.authorization, "https://tracker.invalid.forged.invalid/file")).status).toBe(204);
    expect(f.db.query("SELECT id FROM indexer_feeds").all()).toEqual([]);
    expect(f.db.query("SELECT id FROM release_inbox").all()).toEqual([]);
    expect(f.repo.jobs.listRecentJobs()).toEqual([]);
    expect(calls).toEqual([]);
  });
  for (const revoke of ["delete", "expire"]) await withServer(async (f, calls) => {
    const path = f.bindTransfer();
    expect(await (await f.stream(path, viewer)).text()).toContain('"code":"FORBIDDEN"');
    expect(f.reads).toEqual([]);
    const reader = (await f.stream(acquisitionEventsPath)).body!.getReader();
    await read(reader, 'data: {"type":"change"}');
    // Revoke after the provider saw an authorized request, before it returns real bytes.
    f.transmission.onRead = () => {
      if (revoke === "delete") f.repo.identity.deleteSession(f.owner.id);
      else f.db.query("UPDATE sessions SET expires_at = ? WHERE id = ?").run(new Date(0).toISOString(), f.owner.id);
      f.events.notify();
    };
    const transfer = await (await f.stream(path)).text();
    const changes = await read(reader);
    const session = f.repo.identity.getSessionByTokenHash(f.owner.token_hash);
    if (revoke === "delete") expect(session).toBeNull();
    else expect(session?.expires_at).toBe(new Date(0).toISOString());
    expect(f.reads).toEqual([["torrent-get", [f.hash]]]);
    for (const tail of [changes, transfer]) {
      expect(tail).toContain("event: return");
      expect(tail).not.toContain("serialized-error");
      expect(tail).not.toContain('"type":"change"');
      expect(tail).not.toContain('"sample"');
    }
    expect(calls).toEqual([]);
  });
  await scheduled(true);
}

async function scheduled(replay: boolean) {
  const root = await realpath(await mkdtemp(join(tmpdir(), "podible-tick-")));
  const path = join(root, "worker.sqlite");
  const hour = 3_600_000;
  let now = Math.ceil(Date.now() / hour) * hour;
  using clock = spyOn(Date, "now").mockImplementation(() => now);
  using ticks = spyOn(periodic, "scheduleTick");
  using admissions = spyOn(periodic, "admitPeriodic");
  const providers: string[] = [];
  async function boot(expected: number) {
    using db = openDatabase(path);
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    const previous = ticks.mock.calls.length;
    const before = admissions.mock.calls.length;
    const deadline = performance.now() + 1500;
    const kinds = ["reconcile", "indexer_feed_sync"] as const;
    const finished = () => kinds.every(kind => repo.jobs.listJobsByType(kind).filter(row => row.status === "succeeded").length >= expected);
    await runWorker({ db: repo.db, getSettings: () => settings, onLog() {},
      indexerFeedMediaSources: async media => { providers.push(media); return []; },
      shouldStop: () => performance.now() > deadline || (ticks.mock.calls.length > previous && finished()) });
    expect(ticks.mock.calls.length).toBeGreaterThan(previous);
    expect(ticks.mock.calls[previous]![2]).toBe(now);
    expect(admissions.mock.calls.slice(before).map(([job]) => job.type)).toEqual([...kinds]);
    expect(admissions.mock.results.slice(before).map(result => result.type)).toEqual(["return", "return"]);
    expect(finished()).toBe(true);
    for (const kind of kinds) expect(repo.jobs.listJobsByType(kind)).toHaveLength(expected);
    return kinds.map(kind => repo.jobs.listJobsByType(kind).map(job => [job.id, operationRow(repo.db, job.id)!.id]));
  }
  try {
    {
      using db = openDatabase(path);
      const repo = testStores(db);
      const settings = repo.settings.ensureSettings();
      settings.libraryRoot = join(root, "books");
      await mkdir(settings.libraryRoot);
      settings.torznab = [{ name: "Local", baseUrl: "https://indexer.invalid/api" }];
      repo.settings.updateSettings(settings);
      repo.catalog.createBook({ title: "Local", author: "Fixture" });
    }
    const first = await boot(1);
    expect(providers).toContain("audio");
    const reads = [...providers];
    if (replay) {
      expect(await boot(1)).toEqual(first);
      expect(providers).toEqual(reads);
      now += hour;
      await boot(2);
      expect(providers).toEqual([...reads, ...reads]);
    }
  } finally { await rm(root, { recursive: true, force: true }); }
}
