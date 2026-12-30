import { operationRow } from "../fixtures/operation-row";
import { expect, spyOn, test } from "bun:test";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { seerrInstance } from "../../src/media/seerr";
import { testStores } from "../fixtures/stores";
import * as admission from "../../src/tv/admission";
import { configuredTvCatalog } from "../../src/tv/catalog";
import { tvSeerrFeedKey, type TvSyncServices } from "../../src/tv/sync";
import type { SeerrTvRequest } from "../../src/tv/upstream";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/pressure";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";
import { dispatchUntil } from "./upgrade";

test("A1.1 dispatch every RPC and replay Kindling sessions through the server", async () => {
  const { applicationWire, replayKindling, traceApplicationWire } = await import("./application-wire");
  using wire = applicationWire();
  await traceApplicationWire(wire);
  await replayKindling(wire);
});

test("A1.1 preserve wire errors and reject invalid or unauthorized writes without effects", async () => {
  const { rejectInvalidWire } = await import("./application-wire");
  await rejectInvalidWire();
});

test("A1.2 trace HTTP actions webhooks streams and scheduled ticks to application owners", async () => {
  const { traceIngress } = await import("./application-ingress");
  await traceIngress();
});

test("A1.2 reject forged webhooks stop revoked streams and deduplicate repeated ticks", async () => {
  const { rejectIngress } = await import("./application-ingress");
  await rejectIngress();
});

type TvHost = Awaited<ReturnType<typeof fixture>>;
const selection = { tmdbId: 70, seasonNumbers: [1] };
const season = ["tvdb:7001", "tvdb:7002", "tvdb:7003"];
const cursor = "2024-01-01T00:00:00.000Z", through = "2024-01-02T00:00:00.000Z";
type Feed = { baselineId: number; cursor: string };
type TvReply<M> = M extends "sync" ? { jobId: number } : { request: { requestId: number; targetId: number } };

function tvIngress(f: TvHost) {
  const root = join(f.root, "tv");
  mkdirSync(root,{recursive:true});
  const { settings } = f;
  settings.movies.tmdbAccessToken = "fixture";
  settings.movies.seerr = { url: "https://seerr.invalid", apiKey: "fixture", pollIntervalMinutes: 1 };
  Object.assign(settings.tv, { managedRoot: root, plexSectionId: "9", plexViewPath: "/fixture/tv",
    sonarrUrl: "https://sonarr.invalid", sonarrApiKey: "fixture" });
  f.repo.settings.updateSettings(settings);
  const viewer = f.repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer", isAdmin: false });
  const linked = f.repo.identity.upsertUser({ provider: "plex", providerUserId: "81", username: "linked", isAdmin: false });
  for (const [token, user] of [["viewer", viewer], ["linked", linked], ["admin", f.user]] as const)
    f.repo.identity.createSession(user.id, hashSessionToken(token), null, "browser");

  const instance = seerrInstance(settings.movies.seerr.url), feed = tvSeerrFeedKey(instance);
  f.repo.settings.setJsonState(feed, { baselineId: 40, cursor });
  const approval: SeerrTvRequest = { id: 41, status: 2, type: "tv", is4k: false, createdAt: through, updatedAt: through,
    media: { tmdbId: 70, tvdbId: 700 }, requestedBy: { id: 42, plexId: 81, displayName: "viewer" },
    seasons: [{ seasonNumber: 1, status: 2 }] };
  const reads: string[] = [];
  const tvSyncServices: TvSyncServices = {
    source: {
      async changes(since) { reads.push(since); return { requests: [approval], through }; },
      async latest() { throw Error("Unexpected activation"); },
      async request() { throw Error("Unexpected backfill"); },
    },
    catalog: { async resolveSeerr() { return fixtureTvEntry(); } },
    async enrich() { throw Error("Unexpected anime projection"); },
  };
  const media = fixtureServices(root, undefined, fixtureTvEntry());
  media.addRelease("S01E01", [season[0]!]);
  const services = { tvSyncServices, tvServices: media.services };
  function send(method: string, token: string, params: object) {
    const handler = createPodibleFetchHandler(f.repo.db, Date.now(), null);
    return handler(new Request("http://localhost/rpc", {
      method: "POST", headers: { cookie: "podible_session=" + token, "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tv." + method, params }),
    }));
  }
  async function rpc<M extends "sync" | "request" | "withdraw" | "myRequest">(method: M, token: string, params: object) {
    const response = await send(method, token, params);
    expect(response.status).toBe(200);
    const body = await response.json() as { result: TvReply<M> };
    expect(body).toHaveProperty("result");
    return body.result;
  }
  return { viewer, linked, feed, instance, reads, media, services, send, rpc };
}

// Trace each decision on its writer's connection. The other connection
// cannot see the worker's changes until its outer guarded transaction ends.
function tvOperations({db}: TvHost["repo"]) {
  return db.query("SELECT receipt,status FROM operations WHERE kind='acquisition' AND id LIKE 'acquisition:tv:%'").values();
}

function traceAdmissions(f: TvHost, worker?: TvHost["repo"]) {
  const admit = admission.admitTvDemand;
  const trace: unknown[] = [];
  const probe = spyOn(admission, "admitTvDemand").mockImplementation(input => {
    const writer = input.source === "seerr" && worker ? worker : f.repo;
    const state = () => [writer.tv.requests().length, tvOperations(writer).length];
    const before = state();
    const result = admit(input);
    trace.push([input.source, result.map(row => row.requestId), before, state()]);
    return result;
  });
  return { trace, [Symbol.dispose]: () => probe.mockRestore() };
}

function sharedClaims(f: TvHost, ingress: ReturnType<typeof tvIngress>, direct: number, targetId: number) {
  const origins = f.repo.tv.origins();
  expect(origins).toMatchObject([{ instance: ingress.instance, externalRequestId: 41, source: { request: { id: 41, is4k: false } } }]);
  const imported = origins[0]!.requestId;
  expect(imported).not.toBe(direct);
  for (const [id, user, source] of [[direct, ingress.viewer, "direct"], [imported, ingress.linked, "seerr"]] as const) {
    expect(f.repo.tv.requestById(id)).toMatchObject({ user_id: user.id, target_id: targetId, withdrawn_at: null });
    const episodes = f.repo.tv.requestedEpisodes(id);
    expect(episodes.map(ep => ep.key)).toEqual(season);
    expect(f.db.query("SELECT item_id,user_id,source FROM lifecycle_demands WHERE id=? AND withdrawn_at IS NULL ORDER BY item_id")
      .values("tv:" + id)).toEqual(episodes.map(ep => [`tv:${targetId}:${ep.id}`, user.id, source]));
  }
  const attempts = f.repo.tv.acquisitions(targetId);
  expect(attempts).toHaveLength(1);
  const attempt = attempts[0]!, jobId = f.repo.jobs.acquisitionReceipt("tv:"+attempt.id);
  expect(tvOperations(f.repo)).toEqual([[jobId, "ready"]]);
  const aired = f.repo.tv.requestedEpisodeIds(direct)[0]!;
  expect(f.repo.tv.batchDemand(attempt)).toEqual(new Map([[aired, [direct, imported].sort((a, b) => a - b)]]));
  return { imported, attempt, jobId, aired };
}

async function publishOnce(f: TvHost, ingress: ReturnType<typeof tvIngress>, jobId: number, syncId: number) {
  await dispatchUntil(f, ingress.services, () => [jobId, syncId].every(id => f.repo.jobs.getJobStatus(id) === "succeeded"));
  expect(tvOperations(f.repo)).toEqual([[jobId, "done"]]);
  expect(ingress.media.sourceAdds).toBe(1);
  expect(ingress.media.stats).toMatchObject({ snatches: 1, removals: 0 });
  expect(f.db.query("SELECT COUNT(*) FROM lifecycle_acquisitions").values()).toEqual([[1]]);
  expect(f.db.query("SELECT COUNT(*) FROM lifecycle_acquisition_transfers").values()).toEqual([[1]]);
  // One new reservation and one join, never a new admission on either replay.
  const acquisition = operationRow(f.repo.db, jobId)!.id.slice('acquisition:'.length);
  expect(f.db.query(`SELECT reference ->> '$.receipt.primary.acquisition.id', reference ->> '$.receipt.primary.shared'
    FROM lifecycle_events WHERE event LIKE 'admission:%' ORDER BY 2`).values()).toEqual([[acquisition, 0], [acquisition, 1]]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
}

test("A1.3 admit user and Seerr demand once through the same operation", async () => {
  await using f = await fixture();
  const ingress = tvIngress(f);
  using workerDb = openDatabase(f.db.filename);
  const worker = testStores(workerDb);
  using owner = traceAdmissions(f, worker);
  const entered = Promise.withResolvers<void>(), resume = Promise.withResolvers<void>();
  using catalog = spyOn(configuredTvCatalog(f.settings), "resolve").mockImplementation(async () => {
    entered.resolve();
    await resume.promise;
    return fixtureTvEntry();
  });
  const { jobId: syncId } = await ingress.rpc("sync", "admin", {});
  const pending = ingress.rpc("request", "viewer", selection);
  await entered.promise;
  try {
    expect(f.db.inTransaction).toBe(false);
    expect(await operationDispatcher({ ...f.context, db: worker.db, ...ingress.services })()).toBe(true);
    expect(worker.jobs.getJobStatus(syncId)).toBe("succeeded");
    expect(f.repo.tv.requests()).toHaveLength(1);
    expect(tvOperations(f.repo)).toEqual([[expect.any(Number), "ready"]]);
  } finally {
    resume.resolve();
    await Promise.allSettled([pending]);
  }
  const { request } = await pending;
  const { imported, jobId, attempt } = sharedClaims(f, ingress, request.requestId, request.targetId);
  expect(attempt.request_id).toBe(imported);
  expect(owner.trace).toEqual([
    ["seerr", [imported], [0, 0], [1, 1]],
    ["viewer", [request.requestId], [1, 1], [2, 1]],
  ]);
  expect(request).toMatchObject({ requestedEpisodes: 3, futureEpisodes: 2, availableEpisodes: 0,
    acquisitions: [{ id: attempt.id, jobId: null, status: "queued", decision: null }] });
  expect(ingress.reads).toEqual([cursor]);
  expect(f.repo.settings.getJsonState<Feed>(ingress.feed)).toEqual({ baselineId: 40, cursor: through });
  await publishOnce(f, ingress, jobId, syncId);
  for (const [token, requestId] of [["viewer", request.requestId], ["linked", imported]] as const)
    expect(await ingress.rpc("myRequest", token, { requestId })).toMatchObject({
      request: { requestId, withdrawn: false, availableEpisodes: 1, futureEpisodes: 2, externalRequestId: null },
    });
});

function extendedEntry() {
  const entry = fixtureTvEntry();
  entry.episodes.push({ key: "tvdb:7005", title: "New", airDate: "2020-01-01", runtimeMinutes: 24,
    numbering: [{ scheme: "tvdb:aired", season: 1, episode: 4, absolute: null, source: "fixture" }] });
  return entry;
}

async function interruptSync(withdraw: "viewer" | "linked") {
  await using f = await fixture();
  const ingress = tvIngress(f);
  using owner = traceAdmissions(f);
  using catalog = spyOn(configuredTvCatalog(f.settings), "resolve").mockImplementation(async () => fixtureTvEntry());
  const entered = Promise.withResolvers<void>(), resume = Promise.withResolvers<void>();
  ingress.services.tvSyncServices.catalog.resolveSeerr = async () => {
    entered.resolve();
    await resume.promise;
    return fixtureTvEntry();
  };
  const { jobId: syncId } = await ingress.rpc("sync", "admin", {});
  // Commit the approval, then interrupt before the feed acknowledges it.
  f.db.exec(`CREATE TEMP TRIGGER interrupt_tv_cursor BEFORE UPDATE ON app_state WHEN NEW.key='${ingress.feed}'
    BEGIN SELECT RAISE(ABORT,'interrupted TV cursor'); END`);
  const pending = operationDispatcher({ ...f.context, ...ingress.services })();
  await entered.promise;
  try {
    expect(f.db.inTransaction).toBe(false);
    const lost = await ingress.send("request", "viewer", selection);
    await lost.body!.cancel();
  } finally {
    resume.resolve();
    await expect(pending).rejects.toThrow("interrupted TV cursor");
  }
  const [original] = f.repo.tv.requests(ingress.viewer.id);
  const run = operationRow(f.repo.db, syncId)!.id;
  expect(f.repo.operations.get(run)?.failures).toBe(1);
  await f.reopen();
  expect(f.repo.settings.getJsonState<Feed>(ingress.feed)).toEqual({ baselineId: 40, cursor });
  const { request } = await ingress.rpc("request", "viewer", selection);
  expect(request.requestId).toBe(original!.id);
  const { imported, jobId, attempt, aired } = sharedClaims(f, ingress, request.requestId, request.targetId);
  expect(attempt.request_id).toBe(original!.id);
  expect(request).toMatchObject({ acquisitions: [{ id: attempt.id, jobId: null, status: "queued" }] });
  const withdrawn = withdraw === "viewer" ? request.requestId : imported;
  const survivor = withdraw === "viewer" ? imported : request.requestId;
  expect(await ingress.rpc("withdraw", withdraw, { requestId: withdrawn })).toMatchObject({ request: { withdrawn: true } });
  expect(f.repo.tv.batchDemand(attempt)).toEqual(new Map([[aired, [survivor]]]));
  expect(f.repo.jobs.getJobStatus(jobId)).toBe("queued");
  expect(ingress.media.sourceAdds).toBe(0);
  if (withdraw === "linked") {
    // Refresh may extend this origin's history, but the new aired episode
    // must not reactivate it or widen the surviving viewer's scope.
    ingress.services.tvSyncServices.catalog.resolveSeerr = async () => extendedEntry();
  }
  await publishOnce(f, ingress, jobId, syncId);
  expect(owner.trace).toEqual([
    ["viewer", [original!.id], [0, 0], [1, 1]],
    ["seerr", [imported], [1, 1], [2, 1]],
    ["viewer", [original!.id], [2, 1], [2, 1]],
    ["seerr", [imported], [2, 1], [2, 1]],
  ]);
  expect(ingress.reads).toEqual([cursor, cursor]);
  expect(operationRow(f.repo.db, syncId)!.id).toBe(run);
  expect(f.repo.settings.getJsonState<Feed>(ingress.feed)).toEqual({ baselineId: 40, cursor: through });
  expect(f.repo.tv.requestById(withdrawn)!.withdrawn_at).not.toBeNull();
  expect(f.repo.tv.origin(ingress.instance, 41)?.requestId).toBe(imported);
  expect(f.repo.tv.requestedEpisodes(imported).map(ep => ep.key)).toEqual(withdraw === "linked" ? [...season, "tvdb:7005"] : season);
  const token = withdraw === "viewer" ? "linked" : "viewer";
  expect(await ingress.rpc("myRequest", token, { requestId: survivor })).toMatchObject({
    request: { requestId: survivor, withdrawn: false, requestedEpisodes: 3, availableEpisodes: 1, futureEpisodes: 2 },
  });
}

test("A1.3 replay admission and lose sync without cancelling shared work or downloading twice", async () => {
  await interruptSync("viewer");
  await interruptSync("linked");
});

test("A new catalog member cannot duplicate a lost add or widen its grant across restarts", async () => {
  await using f = await fixture();
  const ingress = tvIngress(f);
  using catalog = spyOn(configuredTvCatalog(f.settings), "resolve").mockImplementation(async () => fixtureTvEntry());
  const { request } = await ingress.rpc("request", "viewer", selection);
  const client = ingress.media.services.client;
  const add = client.ensureAdded.bind(client);
  client.ensureAdded = async input => {
    await add(input);
    f.repo.tv.upsertEntry(extendedEntry());
    throw Error("Interrupted after registration");
  };
  const { services, media } = ingress;
  await expect(dispatchUntil(f, services, () => false)).rejects.toThrow("Interrupted after registration");
  await f.reopen();
  await dispatchUntil(f, services, () => tvOperations(f.repo)[0]?.[1] === "waiting");
  expect(media.sourceAdds).toBe(1);
  expect(f.db.query("SELECT COUNT(*) FROM lifecycle_acquisition_transfers").values()).toEqual([[1]]);
  await f.reopen();
  await dispatchUntil(f, services, () => tvOperations(f.repo)[0]?.[1] === "done");
  expect(media.sourceAdds).toBe(1);
  expect(f.repo.tv.requestedEpisodes(request.requestId).map(ep => ep.key)).toEqual(season);
  expect(f.repo.tv.activeEpisodes(request.targetId).map(ep => ep.episode_id))
    .toEqual([f.repo.tv.requestedEpisodeIds(request.requestId)[0]]);
});

for (const change of ["release eligibility", "the quality profile"]) test(
  "A catalog extension that also changes " + change + " fences the next client write", async () => {
  await using f = await fixture();
  const ingress = tvIngress(f);
  using catalog = spyOn(configuredTvCatalog(f.settings), "resolve").mockImplementation(async () => fixtureTvEntry());
  await ingress.rpc("request", "viewer", selection);
  const { services, media } = ingress;
  const fetch = services.tvServices.fetchMetainfo;
  services.tvServices.fetchMetainfo = async offer => {
    const bytes = await fetch(offer);
    const entry = extendedEntry();
    if (change === "release eligibility") entry.episodes.find(ep => ep.key === season[0])!.airDate = "2099-01-01";
    else f.db.run("UPDATE tv_target_keys SET policy_json=?", [JSON.stringify({
      ...f.settings.movies.qualityPolicy, tiers: [{ resolution: 2160, source: "bluray" }],
    })]);
    f.repo.tv.upsertEntry(entry);
    return bytes;
  };
  await expect(dispatchUntil(f, services, () => false)).rejects.toThrow("Request changed before effect");
  expect(media.sourceAdds).toBe(0);
  expect(f.db.query("SELECT COUNT(*) FROM lifecycle_acquisition_transfers").values()).toEqual([[0]]);
});
