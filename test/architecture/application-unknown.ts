import { forScreenWithdrawal } from "../fixtures/inputs";
import { expect, spyOn } from "bun:test";
import * as io from "../../src/worker/lifecycle/providers";
import { mkdtempSync, readFileSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { linkFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { inspectMetainfo } from "../../src/media/metainfo";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { currentEffects } from "../../src/runtime/execution-effects";
import { bindWorkerFamilies } from "../../src/runtime/family-host";
import { LostLease } from "../../src/runtime/lease";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { album, albumIntegrations, day, itemIds, offer, tracks, workId } from "../fixtures/album";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { catalog, fixtureServices } from "../fixtures/tv-services";

function fixture() {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "unknown-outcomes-")));
  const movie = createFixtureMovieServices(root, "transmission:" + crypto.randomUUID());
  const tv = fixtureServices(root, "transmission:" + crypto.randomUUID());
  const disc = albumIntegrations(root);
  const families = linkFamilies([...productionFamilies, orderedRegistration(disc.policy)], disc.clients);
  function open() {
    const db = openDatabase(join(root, "app.sqlite"));
    const repo = testStores(db);
    const services = {
      movieServices: movie.services,
      tvServices: tv.services,
      ...bindWorkerFamilies(families),
    };
    const handler = createPodibleFetchHandler(repo.db, Date.now(), null, {families, movieServices: movie.services});
    const tick = operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), ...services,
      downloadNetworkAvailable: async () => true, stewardshipAdapters: { retirement: { daemon: null } } });
    async function rpc<T>(method: string, params: object, user = "first") {
      const response = await handler(new Request("http://localhost/rpc", {
        method: "POST", headers: { cookie: "podible_session=" + user, "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
      }));
      const body = await response.json() as { result: T; error?: { message: string } };
      if (body.error) throw Error(body.error.message);
      return body.result;
    }
    const operation = (job: number) => repo.operations.get(repo.jobs.getJobExecution(job)!.run_id)!;
    function due(job: number) {
      expect(db.run("UPDATE operations SET due_ms=0 WHERE id=?", [operation(job).id]).changes).toBe(1);
    }
    if (!services.itemServices) throw Error("Missing registered worker services");
    return { db, repo, rpc, tick, operation, due, retirement: services.itemServices.retirement };
  }
  let app = open();
  const settings = app.repo.settings.ensureSettings();
  settings.movies = { ...settings.movies, managedRoot: root, plexViewPath: "/data/views/plex/movies" };
  settings.tv = { ...settings.tv, managedRoot: root, plexViewPath: "/data/views/plex/tv" };
  app.repo.settings.updateSettings(settings);
  const users = ["first", "second"].map(username => {
    const user = app.repo.identity.upsertUser({ provider: "local", providerUserId: username, username, isAdmin: false });
    app.repo.identity.createSession(user.id, hashSessionToken(username), null, "browser");
    return user.id;
  });
  function reopen() {
    app.db.close();
    app = open();
    return app;
  }
  return {
    movie, tv, users, disc, get app() { return app; }, reopen,
    // Stop the original dispatcher even from persisting a retry. Only advance
    // the lease clock; leave its in-flight operation and journals untouched.
    loseReply(job: number): never {
      expect(currentEffects()?.runId).toBe(app.operation(job).id);
      expect(app.operation(job).status).toBe("running");
      app.due(job);
      throw Error("Lost provider reply");
    },
    async interrupted(job: number) {
      await expect(app.tick()).rejects.toBeInstanceOf(LostLease);
      const saved = app.operation(job);
      expect(saved).toMatchObject({ status: "running", failures: 0, lease: expect.any(String) });
      expect(reopen().operation(job)).toEqual(saved);
      return saved;
    },
    [Symbol.dispose]() {
      app.db.close();
      rmSync(root, { recursive: true, force: true });
    },
  };
}

async function interruptedAdd(media: "movies" | "tv", outcome: "eligible" | "oversize" | "unknown") {
  using f = fixture();
  const ambiguous = outcome === "unknown";
  const { services, downloads, stats } = media === "movies" ? f.movie : f.tv;
  const keys = ["tvdb:201"];
  using providers = spyOn(io,"providers").mockImplementation((settings, format) => ({
    ...io.downloadLocation(settings,format),client:services.client,
    metainfo:offer=>services.fetchMetainfo(offer),
    async search(query) {
      return media === "movies" ? (await f.movie.services.search(fixtureMovie,query)).offers :
        (await f.tv.services.search(f.app.repo.tv.entries()[0]!,query)).offers;
    },
  }));
  const listing = (key: string) => {
    const title = (media === "movies" ? "A Fixture Film 2024 1080p WEB " : "Anime Work Two S02E01 720p WEB ") + key;
    const offer = media === "movies" ? f.movie.addOffer(title,1920) : f.tv.addRelease(title,keys);
    offer.title = title;
    return offer;
  };
  const original = listing("large-original");
  const { client } = services;
  const { ensureAdded, inspect } = client;
  client.inspect = async (ref,files) => {
    if (!downloads.has(ref.nativeId)) throw new TorrentNotFoundError();
    return inspect(ref,files);
  };
  const identity = { clientId: client.id, infoHash: original.infoHash! };
  const settings = f.app.repo.settings.ensureSettings();
  settings[media].maximumReleaseBytes = original.sizeBytes!;
  f.app.repo.settings.updateSettings(settings);
  async function request(index: number) {
    if (media === "movies") {
      const user = index ? "second" : "first";
      const { request } = await f.app.rpc<{ request: { id: number; acquisition: { id: number } } }>(
        "movies.request", { tmdbId: fixtureMovie.tmdbId }, user);
      const params = { requestId: request.id };
      return {
        job: f.app.repo.jobs.acquisitionReceipt("movie:"+request.acquisition.id),
        async available() {
          const result = await f.app.rpc<{ request: { available: boolean } }>("requests.get", params, user);
          return result.request.available;
        },
        withdraw: () => f.app.rpc("requests.withdraw", params, user),
      };
    }
    const { repo } = f.app;
    const { requestId } = repo.tv.request(f.users[index]!, catalog(), repo.settings.ensureSettings().movies.qualityPolicy, keys);
    const { acquisition } = repo.jobs.admit({kind:"tv",requestId,reason:"initial"}).primary!;
    return {
      job: repo.jobs.acquisitionReceipt(acquisition.id),
      available: () => f.app.repo.tv.missingEpisodes(requestId).length === 0,
      withdraw: () => withdrawMediaRequest(forScreenWithdrawal(f.app.repo), "tv", requestId),
    };
  }
  const { job, available, withdraw } = await request(0);
  const sends: string[] = [];
  client.ensureAdded = async input => {
    sends.push(inspectMetainfo(input.metainfo).infoHash);
    const ref = await ensureAdded(input);
    if (sends.length === 1) f.loseReply(job);
    return ref;
  };
  const saved = await f.interrupted(job);
  expect(saved.stage).toBe("run");
  const acquisitionId = saved.id.slice("acquisition:".length);
  const intent = () => f.app.db.query<{action:string},[string]>(`
    SELECT decision->'$.effects[0].action' AS action FROM lifecycle_engine_events
    WHERE acquisition_id=? AND decision->>'$.effects[0].action.kind'='add' ORDER BY turn`).all(acquisitionId);
  const pinned = intent();
  expect(pinned).toHaveLength(1);
  expect(JSON.parse(pinned[0]!.action)).toMatchObject({
    release:original.key,expected:{revision:identity.infoHash},
    placement:{client:client.id,target:downloads.get(identity.infoHash)!.location.relativePath},
  });
  // A pending add is owned by the durable engine intent until its receipt
  // binds a transfer. A reconciliation must refer to that same intent.
  const holds = () => f.app.db.query<{id:string},[string]>(`
    WITH latest AS (
      SELECT decision->'$.effects[0]' AS effect FROM lifecycle_engine_events
      WHERE acquisition_id=? ORDER BY turn DESC LIMIT 1
    )
    SELECT CASE effect->>'$.action.kind' WHEN 'add' THEN effect->>'$.id'
      WHEN 'reconcile' THEN effect->>'$.action.original' END AS id
    FROM latest WHERE effect->>'$.action.kind' IN ('add','reconcile')`).all(acquisitionId);
  const links = () => f.app.db.query<{client_id:string; native_id:string; offer_key:string},[string]>(`
    SELECT t.client_id,t.native_id,t.offer_key FROM lifecycle_transfers t
    JOIN lifecycle_source_pairs p ON p.transfer_id=t.id WHERE p.acquisition_id=?`).all(acquisitionId);
  const prior = holds();
  expect(prior).toHaveLength(1);
  expect(links()).toEqual([]);

  // The provider no longer lists the original. Only the lowered byte limit
  // justifies a replacement, and only after observing that original.
  (media === "movies" ? f.movie : f.tv).clearOffers();
  const smaller = listing("small");
  settings[media].maximumReleaseBytes = outcome === "eligible" ? null : smaller.sizeBytes!;
  f.app.repo.settings.updateSettings(settings);
  const joined = await request(1);
  expect(joined.job).toBe(job);
  const reads: string[] = [];
  client.inspect = async (ref, files) => {
    reads.push(ref.nativeId);
    const row = await inspect(ref, files);
    if (reads.length === 1) {
      expect(ref).toEqual({ clientId: client.id, nativeId: identity.infoHash });
      expect(currentEffects()?.runId).toBe(saved.id);
      expect(row.state).toBe("inactive");
      expect(holds()).toEqual(prior);
      if (ambiguous && media === "tv") throw Error("Client unavailable");
      if (ambiguous) return { ...row, location: { ...row.location, relativePath: "other-owner" } };
    }
    return row;
  };
  function settled() {
    expect(reads[0]).toBe(identity.infoHash);
    expect(holds()).toEqual([]);
    expect(links()).toMatchObject([{ client_id: client.id, native_id: identity.infoHash, offer_key: original.key }]);
  }
  const movieSearch = f.movie.services.search, tvSearch = f.tv.services.search;
  f.movie.services.search = async (...args) => { settled(); return movieSearch(...args); };
  f.tv.services.search = async (...args) => { settled(); return tvSearch(...args); };
  if (ambiguous) {
    if (media === "tv") {
      // Only size policy is mutable. A different root cannot inspect the old pin.
      f.app.repo.settings.updateSettings({ ...settings, tv: { ...settings.tv, managedRoot: join(settings.tv.managedRoot, "other") } });
      await expect(f.app.tick()).rejects.toThrow("TV configuration or request changed");
      expect(reads).toEqual([]);
      expect(holds()).toEqual(prior);
      f.app.repo.settings.updateSettings(settings);
      f.app.due(job);
    }
    await expect(f.app.tick()).rejects.toThrow(media === "tv" ? "Client unavailable" : "Interrupted registration changed identity or layout");
    expect(f.reopen().operation(job)).toMatchObject({ id: saved.id, stage: saved.stage, state_json: saved.state_json });
    expect(reads).toEqual([identity.infoHash]);
    expect(holds()).toEqual(prior);
    expect(links()).toEqual([]);
    expect(sends).toEqual([identity.infoHash]);
    expect(stats).toMatchObject({ searches: 1, probes: 0, scans: 0 });
    expect(f.app.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
  } else {
    expect(await f.app.tick()).toBe(true);
    expect(reads[0]).toBe(identity.infoHash);
    f.app.repo.operations.signalTransfers();
    if (f.app.operation(job).status !== "done") expect(await f.app.tick()).toBe(true);
    expect(f.reopen().operation(job)).toMatchObject({ id: saved.id, status: "done" });
    const replace = outcome === "oversize";
    expect(sends).toEqual(replace ? [identity.infoHash, smaller.infoHash!] : [identity.infoHash]);
    expect(stats.searches).toBe(replace ? 2 : 1);
    expect(links().map(row => row.native_id).sort()).toEqual([...sends].sort());
    expect(holds()).toEqual([]);
    expect(f.app.repo.activityReads.decisions([job]).get(job)!.map(row => row.reason))
      .toEqual(replace ? [null, "oversize", null] : [null]);
    expect(f.app.repo.releaseHealth.isOfferBlocked(original)).toBe(false);
    expect(downloads.get(replace ? smaller.infoHash! : identity.infoHash)?.written).toBe(true);
  }
  expect(await available()).toBe(!ambiguous);
  expect(await joined.available()).toBe(!ambiguous);
  if (ambiguous) {
    // Withdrawing both claims changes the job's purpose, not its add identity.
    await withdraw();
    await joined.withdraw();
    expect(f.reopen().operation(job)).toMatchObject({ id:saved.id,stage:"run" });
    expect(intent()).toEqual(pinned);
    expect(holds()).toEqual(prior);
    client.inspect = async (ref, files) => {
      expect(currentEffects()?.runId).toBe(saved.id);
      reads.push(ref.nativeId);
      return inspect(ref, files);
    };
    expect(await f.app.tick()).toBe(true);
    expect(f.reopen().operation(job).status).toBe("cancelled");
    expect(reads).toEqual([identity.infoHash, identity.infoHash]);
    settled();
    expect(sends).toEqual([identity.infoHash]);
    expect(stats).toMatchObject({ searches: 1, probes: 0, scans: 0 });
  }
  expect(downloads.get(identity.infoHash)?.resumed).toBe(outcome === "eligible");
  expect(stats).toMatchObject({ removals: 0, quiesces: 0, rechecks: 0 });
}

type ItemResult = { requestId: string; acquisitionId: string | null };

async function interruptedPublication(ambiguous: boolean) {
  using f = fixture();
  const { clients: { publisher, indexer }, published, registrations, policy } = f.disc;
  const first = await f.app.rpc<ItemResult>("items.request", album);
  const job = f.app.repo.jobs.acquisitionReceipt(first.acquisitionId!);
  const { publish, submitted, retract, verify } = publisher;
  const calls: string[] = [];
  publisher.publish = async (version, coverage) => {
    calls.push("publish");
    await publish(version, coverage);
    f.loseReply(job);
  };
  const saved = await f.interrupted(job);
  expect(saved.stage).toBe("verify");
  const { versionId } = JSON.parse(saved.state_json!);
  const bindings = structuredClone(published.get(versionId)!);
  expect(bindings.map(row => row.itemId).sort()).toEqual(itemIds);
  const publications = () => f.app.db.query(
    "SELECT item_id, version_id, status FROM lifecycle_publications ORDER BY item_id").values();
  const staged = itemIds.map(id => [id, versionId, "staged"]);
  expect(publications()).toEqual(staged);

  // Only the opening is still wanted. The two tracks share one physical file.
  const opening = tracks[0]!, encore = tracks[1]!;
  policy.resolve = async () => ({ workId, items: [opening] });
  await f.app.rpc<ItemResult>("items.request", album, "second");
  await f.app.rpc("items.withdraw", { requestId: first.requestId });
  indexer.search = async () => { calls.push("search"); return [offer("replacement")]; };
  publisher.submitted = async (version, ids) => {
    calls.push("submitted");
    expect(currentEffects()?.runId).toBe(saved.id);
    expect(version).toBe(versionId);
    expect([...ids].sort()).toEqual(itemIds);
    if (ambiguous) throw Error("Publisher receipt unavailable");
    return submitted(version, ids);
  };
  publisher.retract = async (version, ids) => {
    calls.push("retract");
    expect([version, ids]).toEqual([versionId, [encore.id]]);
    await retract(version, ids);
  };
  publisher.verify = async (version, coverage) => {
    calls.push("verify");
    expect([version, coverage]).toEqual([versionId, bindings.filter(row => row.itemId === opening.id)]);
    return verify(version, coverage);
  };
  if (ambiguous) {
    await expect(f.app.tick()).rejects.toThrow("Publisher receipt unavailable");
    expect(f.reopen().operation(job)).toMatchObject({ id: saved.id, stage: saved.stage, state_json: saved.state_json });
    expect(calls).toEqual(["publish", "submitted"]);
    expect(publications()).toEqual(staged);
    expect(published.get(versionId)).toEqual(bindings);
  } else {
    expect(await f.app.tick()).toBe(true);
    expect(f.reopen().operation(job)).toMatchObject({ id: saved.id, status: "done" });
    expect(calls).toEqual(["publish", "submitted", "retract", "submitted", "verify", "submitted"]);
    expect(publications()).toEqual([[opening.id, versionId, "active"]]);
    expect(published.get(versionId)).toEqual(bindings.filter(row => row.itemId === opening.id));
  }
  expect(registrations).toEqual(["original"]);
  expect(f.disc.rpc.sends).toEqual([]);
  expect(readFileSync(f.disc.disc("original").path)).toEqual(Buffer.alloc(4096, "original"));
}

async function interruptedRemoval(ambiguous: boolean) {
  using f = fixture();
  const { state, records, published, rpc, removals, registrations } = f.disc;
  const first = await f.app.rpc<ItemResult>("items.request", album);
  expect(await f.app.tick()).toBe(true);
  expect(f.app.operation(f.app.repo.jobs.acquisitionReceipt(first.acquisitionId!)).status).toBe("done");
  const [version] = published.keys();
  const { transfer } = offer("original");
  const record = records.get(transfer.id)!;
  const { jobId } = await f.app.rpc<{jobId:number | null}>("items.withdraw", { requestId: first.requestId });
  const job = jobId!;
  state.seedSeconds = 30 * day;
  const expired = new Date(Date.now() - 31 * day * 1000).toISOString();
  expect(f.app.db.run("UPDATE lifecycle_requests SET withdrawn_at=? WHERE withdrawn_at IS NOT NULL", [expired]).changes).toBe(1);
  f.app.due(job);
  const { removeRecord } = f.app.retirement;
  f.app.retirement.removeRecord = async (...args) => {
    await removeRecord(...args);
    f.loseReply(job);
  };
  const saved = await f.interrupted(job);
  expect(records.has(transfer.id)).toBe(false);
  expect(rpc.sends).toEqual([record.id]);
  const unfinished = () => f.app.repo.itemJobs.retirement.unfinished();
  const [command] = unfinished();
  expect(command).toMatchObject({ workId, transfer });
  const intent = () => f.app.repo.itemJobs.retirement.removal(workId, transfer, command!.operationId).prior;
  const pending = intent();
  expect(pending).toMatchObject({ phase: "dispatching", clientId: transfer.clientId, infoHash: transfer.nativeId });
  await expect(f.app.rpc("items.request", album, "second")).rejects.toThrow("Item retirement in progress");
  rpc.reads.length = 0;
  if (ambiguous) {
    // Same hash, files and path, but a different instance in the daemon.
    const replacement = { ...record, id: record.id + 100 };
    records.set(transfer.id, replacement);
    expect(await f.app.tick()).toBe(true);
    expect(f.reopen().operation(job)).toMatchObject({ id: saved.id, status: "waiting" });
    expect(intent()).toEqual(pending);
    expect(unfinished()).toEqual([command!]);
    expect(records.get(transfer.id)).toBe(replacement);
    await expect(f.app.rpc("items.request", album, "second")).rejects.toThrow("Item retirement in progress");
  } else {
    // A new source hold bars another removal but cannot hide a dispatched one.
    f.app.db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES(?,?,?)",
      [version!, transfer.clientId, transfer.nativeId]);
    expect(f.app.repo.itemJobs.retirement.candidates(workId)).toEqual([]);
    expect(await f.app.tick()).toBe(true);
    expect(f.reopen().operation(job)).toMatchObject({ id: saved.id, status: "done" });
    expect(intent()?.phase).toBe("retired");
    expect(unfinished()).toEqual([]);
    expect((await f.app.rpc<ItemResult>("items.request", album, "second")).acquisitionId).toBeNull();
  }
  expect(rpc.reads).toEqual([transfer.nativeId]);
  expect(rpc.sends).toEqual([record.id]);
  expect(removals).toEqual(["original"]);
  expect(registrations).toEqual(["original"]);
  expect(f.app.db.query("SELECT item_id, version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id")
    .values()).toEqual(itemIds.map(id => [id, version]));
  expect(readFileSync(f.disc.disc("original").path)).toEqual(Buffer.alloc(4096, "original"));
}

export async function restartAfterLostReplies() {
  for (const media of ["movies", "tv"] as const) {
    await interruptedAdd(media, "eligible");
    await interruptedAdd(media, "oversize");
  }
  await interruptedPublication(false);
  await interruptedRemoval(false);
}

export async function holdAmbiguousEffects() {
  await interruptedAdd("movies", "unknown");
  await interruptedAdd("tv", "unknown");
  await interruptedPublication(true);
  await interruptedRemoval(true);
}
