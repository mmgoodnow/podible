import { expect, spyOn, test } from "bun:test";
import { indexerCooldown, IndexerSearchError } from "@podible/application/providers";
import { openDatabase } from "../../src/db";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { operationalView } from "../../src/application/admin-activity";
import { availableCatalog, catalogTvEntry, recentCatalog } from "../../src/application/catalog";
import { getMovie } from "../../src/application/movies";
import { getTvRequest, myTvRequest, myTvRequestCards } from "../../src/application/tv";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import { film, hdAndPending4k, moviePages, tvPages, videoFixture } from "./application-video";
import { compareAudiences, denyStaleReads } from "./application-audience";

test("A5.3 compare account and media projections for each audience on the wire", async () => {
  await compareAudiences();
}, 30_000);

test("A5.3 deny forged and stale reads without leaking private fields in events or errors", async () => {
  await denyStaleReads();
}, 30_000);

test("A5.1 keep 1080p playable across pages before and after separate 4K verification", async () => {
  await using f = await videoFixture();
  using calls = spyOn(rpcInvoker, "invoke");
  const pair = await hdAndPending4k(f);
  const { hd, uhd } = pair;
  const incumbent = ["movie:" + hd.targetId, "movie:" + f.repo.movies.target(hd.targetId)!.active_version_id, "active"];
  expect(f.selections()).toEqual([incumbent]);
  const before = await moviePages(f, pair, false);
  expect(before.ops.activeAcquisitions).toMatchObject([{ targetId: uhd.targetId, job: { id: uhd.acquisition!.id } }]);
  f.movie.addOffer("new-uhd", 3840);
  const observed: string[][] = [];
  f.movie.services.library.verify = async (movie, paths) => {
    expect(movie.tmdbId).toBe(hd.movie.tmdbId);
    observed.push(paths);
    expect(f.selections()).toEqual([incumbent]);
    expect((await moviePages(f, pair, false)).pending.stage).toBe("publishing");
    return true;
  };
  await f.run("movie", uhd.acquisition!.id);
  const after = await moviePages(f, pair, true);
  expect(after.pending.state).toBe("available");
  expect(after.ops.activeAcquisitions).toEqual([]);
  expect(f.selections()).toEqual([incumbent, ["movie:" + uhd.targetId, "movie:" + f.repo.movies.target(uhd.targetId)!.active_version_id, "active"]]);
  expect(observed).toEqual([[expect.stringContaining("/fixture/movies/")]]);
  expect(f.movie.stats).toMatchObject({ snatches: 2, scans: 2, removals: 0 });
  expect(calls.mock.calls.map(([, owner]) => owner)).toEqual(expect.arrayContaining([recentCatalog, availableCatalog, getMovie, operationalView]));

  // A lost seal must not be hidden by either the event or the still-selected key.
  const selected = f.selections();
  f.db.run("UPDATE lifecycle_versions SET file_manifest=NULL WHERE id=?", [selected[1]![1]!]);
  const damaged = await moviePages(f, pair, false);
  expect(damaged.pending.stage).not.toBe("available");
  expect(f.selections()).toEqual(selected);
  expect(f.movie.stats).toMatchObject({ snatches: 2, scans: 2, removals: 0 });
});

test("A5.1 reject false 4K readiness after job success scan or failed verification", async () => {
  await using f = await videoFixture();
  const pair = await hdAndPending4k(f);
  const { uhd } = pair;
  const before = f.selections();
  await f.run("movie", uhd.acquisition!.id, "waiting");
  const missed = await moviePages(f, pair, false);
  expect(missed.pending).toMatchObject({ acquisition: { status: "queued" }, state: "waiting-for-release" });
  expect(missed.ops.summary.waiting).toBe(1);
  expect(f.selections()).toEqual(before);
  expect(f.movie.stats).toMatchObject({ scans: 1, snatches: 1 });
  f.movie.addOffer("unverified", 3840);
  const retry = await f.rpc("requests.retry", { requestId: uhd.id });
  const runId = "acquisition:movie:" + retry.request.acquisition!.id;
  expect(retry.request.acquisition!.id).toBe(uhd.acquisition!.id);
  using verification = spyOn(f.movie.services.library, "verify").mockResolvedValue(false);
  expect(await f.tick()).toBe(true);
  f.repo.operations.signalTransfers();
  expect(await f.tick()).toBe(true);
  expect(f.movie.stats.scans).toBe(2);
  expect(verification).toHaveBeenCalled();
  expect(f.selections()).toEqual(before);
  expect(f.db.query("SELECT id FROM lifecycle_versions WHERE acquisition_id=?").values("movie:"+uhd.acquisition!.id))
    .toEqual([[expect.any(String)]]);
  expect(f.db.query(`SELECT event->>'$.receipt.result.value.result.kind' FROM lifecycle_engine_events
    WHERE acquisition_id=? AND event->>'$.receipt.result.kind'='publication' ORDER BY turn DESC LIMIT 1`)
    .values("movie:"+uhd.acquisition!.id)).toEqual([["pending"]]);
  const pending = await moviePages(f, pair, false);
  expect(pending.pending.stage).toBe("publishing");
  expect(pending.ops.incidents).toEqual([]);
  // A negative Plex observation stays pending. A failed observation must
  // identify this acquisition in Activity without exposing provider details.
  const op = f.repo.operations.get(runId)!;
  const cursor = JSON.parse(op.state_json!);
  expect(cursor.wake).toBe("publication-poll");
  verification.mockRejectedValue(Error("Plex verification failed: provider private diagnostic"));
  expect(f.repo.operations.signalPublications(cursor.source)).toBe(1);
  await expect(f.tick()).rejects.toThrow("Plex verification failed");
  const failed = await moviePages(f, pair, false);
  expect(failed.pending.acquisition?.id).toBe(retry.request.acquisition!.id);
  expect(failed.ops.incidents).toMatchObject([{ jobId: f.repo.jobs.acquisitionReceipt("movie:"+uhd.acquisition!.id) }]);
  expect(JSON.stringify(failed)).not.toContain("provider private diagnostic");
  expect(failed.pending.events.some(event => event.stage === "available")).toBe(false);
  for (let i=0; i<4; i++) {
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready'",[runId]);
    await expect(f.tick()).rejects.toThrow("Plex verification failed");
  }
  expect(f.repo.operations.get(runId)?.status).toBe("failed");
  expect((await moviePages(f, pair, false)).pending.state).toBe("blocked");
  verification.mockResolvedValue(true);
  const resumed = await f.rpc("requests.retry",{requestId:uhd.id});
  expect(resumed.request.acquisition!.id).toBe(uhd.acquisition!.id);
  await f.run("movie", uhd.acquisition!.id);
  expect((await moviePages(f, pair, true)).ops.incidents).toEqual([]);
  expect(f.movie.stats).toMatchObject({ snatches: 2, removals: 0 });
});

test("A5.1 only the current viewer can retry a parked search once across restart without bypassing cooldown", async () => {
  await using f = await videoFixture();
  const { request } = await f.rpc("movies.request", film);
  const acquisition = request.acquisition!.id;
  const row = () => f.repo.operations.get("acquisition:movie:"+acquisition)!;
  await f.run("movie", acquisition, "waiting");
  const params = { requestId: request.id };
  const before = row();
  expect((await f.send("requests.retry", params, "two")).error?.code).toBe(-32003);
  expect(row()).toEqual(before);
  const retry = () => f.rpc("requests.retry", params);
  await retry();
  await retry();
  expect(row().status).toBe("ready");
  const run = async () => {
    using db = openDatabase(f.db.filename);
    const tick = operationDispatcher({ db, getSettings: () => f.repo.settings.ensureSettings(),
      movieServices: f.movie.services, onLog() {} });
    return await tick();
  };
  expect(await run()).toBe(true);
  expect(await run()).toBe(false);
  expect(f.movie.stats.searches).toBe(2);
  expect(row().status).toBe("waiting");
  expect(f.db.query("SELECT count(*) FROM lifecycle_acquisitions").values()).toEqual([[1]]);
  const deadline = Date.now()+300_000;
  using search = spyOn(f.movie.services,"search").mockRejectedValue(
    new IndexerSearchError([indexerCooldown("fixture",deadline)]));
  await retry();
  expect(await run()).toBe(true);
  const hold = row();
  expect(hold.status).toBe("waiting");
  expect(JSON.parse(hold.state_json!).searchHold.until).toBeGreaterThanOrEqual(deadline);
  await retry();
  expect(row()).toEqual(hold);
  expect(await run()).toBe(false);
  expect(search).toHaveBeenCalledTimes(1);
});

test("A5.2 agree on mixed episode readiness across viewer and operator reads", async () => {
  await using f = await videoFixture();
  using calls = spyOn(rpcInvoker, "invoke");
  const { request } = await f.rpc("tv.request", { tmdbId: 70, seasonNumbers: [1, 2] });
  const { requestId, targetId } = request;
  const [ready, failed, retrying, waiting] = f.repo.tv.requestedEpisodeIds(requestId);
  for (const a of request.acquisitions) await f.run("tv", a.id, "waiting");
  // An explicit retry can wake a shared reservation. The newest operation
  // on the series may belong to an entirely different season.
  const retry = async (episodeId: number) => {
    const response = await f.rpc("tv.retryMyRequest", { requestId, episodeId });
    const owners = f.db.query<{id: string}, [string]>(`
      SELECT a.id FROM lifecycle_acquisition_items m JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
      WHERE item_id=? AND m.reserved=1 AND a.status='open'`).all(`tv:${targetId}:${episodeId}`);
    expect(owners).toHaveLength(1);
    const id = Number(owners[0]!.id.split(":")[1]);
    expect(response.request.acquisitions.map(a=>a.id)).toContain(id);
    return id;
  };
  f.tv.addRelease("first", ["tvdb:7001"]);
  const published = await retry(ready);
  const live = await f.subscribe("one");
  await Promise.all([live(), f.run("tv", published)]);
  expect(f.selections()).toEqual([[`tv:${targetId}:${ready}`, "tv:" + f.repo.tv.activeEpisodes(targetId)[0]!.version_id, "active"]]);

  // Publication hands the rest of the pack to a new shared reservation.
  // Give it one real empty search before retrying a missing member.
  f.tv.clearOffers();
  const remainder = f.repo.tv.acquisitions(targetId).find(row => row.reason === "recovery")!;
  expect(JSON.parse(remainder.decision_json!).batchEpisodeIds).toEqual([failed,retrying]);
  await f.run("tv", remainder.id, "waiting");
  const failure = await retry(failed);
  // Drive the worker through its own retry budget while preserving the
  // original request. Only advance the acquisition's scheduled wake.
  const failedRun = "acquisition:tv:" + failure;
  f.tv.services.search = async () => { throw Error("provider private diagnostic"); };
  for (let attempt = 0; attempt < 6 && f.repo.operations.get(failedRun)?.status !== "failed"; attempt++) {
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready'", [failedRun]);
    await expect(f.tick()).rejects.toThrow();
  }
  expect(f.repo.operations.get(failedRun)?.status).toBe("failed");
  const pending = await retry(retrying);
  expect(f.repo.operations.get("acquisition:tv:" + pending)?.status).toBe("ready");
  const { show } = await tvPages(f, "one", requestId, new Map([
    [ready, "ready"], [failed, "failed"], [retrying, "retrying"], [waiting, "waiting"],
  ]));
  expect(show.progress.seasons.flatMap(s => s.episodes).filter(e => e.retryRequestId === requestId)
    .map(e => e.id)).toEqual([failed, waiting]);
  const ops = await f.activity();
  expect(ops.activeAcquisitions).toMatchObject([{ key: "tv:"+pending, targetId, scope: expect.stringContaining("Season 1"),
    job: { id: f.repo.jobs.acquisitionReceipt("tv:"+pending) } }]);
  expect(ops.incidents).toMatchObject([{ jobId: f.repo.jobs.acquisitionReceipt("tv:"+failure) }]);
  expect(JSON.stringify([ops,show])).not.toContain("provider private diagnostic");
  expect(ops.summary.waiting).toBe(1);
  expect(f.tv.sourceAdds).toBe(1);
  expect(calls.mock.calls.map(([, owner]) => owner)).toEqual(expect.arrayContaining([myTvRequestCards, myTvRequest, catalogTvEntry, getTvRequest, operationalView]));
});

test("A5.2 share verified episodes without widening either request or marking gaps ready", async () => {
  await using f = await videoFixture();
  const { request: first } = await f.rpc("tv.request", { tmdbId: 70, seasonNumbers: [1] });
  const { request: second } = await f.rpc("tv.request", { tmdbId: 70, seasonNumbers: [1, 2] }, "two");
  const { targetId } = first;
  const [a,b,gap,extra] = f.repo.tv.requestedEpisodeIds(second.requestId);
  const claims = () => f.db.query("SELECT user_id,id,item_id FROM lifecycle_demands WHERE withdrawn_at IS NULL ORDER BY user_id,item_id").values();
  const expected = [
    ...[a,b,gap].map(ep => [f.one,"tv:" + first.requestId,`tv:${targetId}:${ep}`]),
    ...[a,b,gap,extra].map(ep => [f.two,"tv:" + second.requestId,`tv:${targetId}:${ep}`]),
  ];
  expect(claims()).toEqual(expected);
  const shared = first.acquisitions[0]!.id;
  expect(second.acquisitions.map(row => row.id)).toContain(shared);
  const pack = f.tv.addPack("shared", ["tvdb:7001","tvdb:7002","tvdb:7000"]);
  const one = await f.subscribe("one"), two = await f.subscribe("two");
  await Promise.all([one(), two(), f.run("tv", shared)]);
  f.tv.clearOffers();
  for (const row of second.acquisitions) await f.run("tv", row.id, row.id === shared ? "done" : "waiting");
  const remainder = f.repo.tv.acquisitions(targetId).find(row => row.reason === "recovery")!;
  expect(JSON.parse(remainder.decision_json!).batchEpisodeIds).toEqual([gap]);
  await f.run("tv", remainder.id, "waiting");
  const version = f.repo.tv.activeEpisodes(targetId)[0]!.version_id;
  expect(f.selections()).toEqual([a,b].map(ep => [`tv:${targetId}:${ep}`, "tv:" + version, "active"]));
  expect(f.repo.tv.version(version)!.files.map(file => file.episodeIds)).toEqual([[a],[b]]);
  expect(f.db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[pack.infoHash!]]);
  expect(new Set(f.repo.tv.downloads(targetId).map(d => d.native_id))).toEqual(new Set([pack.infoHash!]));
  const states = new Map([[a, "ready"], [b, "ready"], [gap, "waiting"]]);
  await tvPages(f, "one", first.requestId, states);
  await tvPages(f, "two", second.requestId, new Map(states).set(extra, "waiting"));
  const jobs = () => f.db.query("SELECT id,status,state_json,due_ms,wake_seq FROM operations WHERE kind='acquisition' ORDER BY id").values();
  const before = jobs(), publications = f.selections();
  expect((await f.send("tv.retryMyRequest", { requestId: first.requestId, episodeId: extra }, "one")).error?.code).toBe(-32602);
  expect((await f.send("tv.retryMyRequest", { requestId: second.requestId, episodeId: gap }, "one")).error?.code).toBe(-32003);
  expect(claims()).toEqual(expected);
  expect(jobs()).toEqual(before);
  expect(f.selections()).toEqual(publications);
  expect(f.tv.sourceAdds).toBe(1);
  expect(f.tv.stats.removals).toBe(0);

  const file = f.repo.tv.version(version)!.files[1]!;
  f.db.run(`INSERT INTO media_content_losses(file_id,namespace,target_id,operation_id,observed_at)
    VALUES(?,'tv-target',?,?,?)`, [file.id, targetId, crypto.randomUUID(), new Date().toISOString()]);
  await tvPages(f, "one", first.requestId, new Map(states).set(b,"waiting"));
  expect(f.selections()).toEqual(publications);
  expect(claims()).toEqual(expected);
  expect(jobs()).toEqual(before);
});
