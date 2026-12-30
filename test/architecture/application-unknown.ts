import { operationRow } from "../fixtures/operation-row";
import { videoProviders } from "../fixtures/video-providers";
import { forScreenWithdrawal } from "../fixtures/inputs";
import { expect } from "bun:test";
import { mkdtempSync, readFileSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { retirementFixture } from "../fixtures/torrent-retirement";
import { assertTorrentDatabaseWritable } from "../../src/db/torrent-records";
import { inspectMetainfo } from "../../src/media/metainfo";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { currentEffects } from "../../src/runtime/execution-effects";
import { LostLease } from "../../src/runtime/lease";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { catalog, fixtureServices } from "../fixtures/tv-services";

function fixture() {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "unknown-outcomes-")));
  const movie = createFixtureMovieServices(root, "transmission:" + crypto.randomUUID());
  const tv = fixtureServices(root, "transmission:" + crypto.randomUUID());
  function open() {
    const db = openDatabase(join(root, "app.sqlite"));
    const repo = testStores(db);
    const services = {
      movieServices: movie.services,
      tvServices: tv.services,
    };
    const handler = createPodibleFetchHandler(repo.db, Date.now(), null, {movieServices: movie.services});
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
    const operation = (job: number) => repo.operations.get(operationRow(repo.db, job)!.id)!;
    function due(job: number) {
      expect(db.run("UPDATE operations SET due_ms=0 WHERE id=?", [operation(job).id]).changes).toBe(1);
    }
    return { db, repo, rpc, tick, operation, due };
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
    movie, tv, users, get app() { return app; }, reopen,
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
  using providers = videoProviders({ movie: f.movie.services, tv: f.tv.services, entry: () => f.app.repo.tv.entries()[0]! });
  const listing = (key: string) => media === "movies" ? f.movie.addOffer(key, 1920) : f.tv.addRelease(key, keys);
  const original = listing("large-original");
  const { client } = services;
  const { ensureAdded, inspect } = client;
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
    const { acquisition } = repo.jobs.admit({kind:"tv",requestId,reason:"initial",seasons:true}).primary!;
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
  const originalResume = client.resume.bind(client);
  client.resume=async ref=>{
    // Starting the torrent is a separate write. Its owner and the start
    // authorization must be committed before this call can escape.
    if (ref.nativeId===identity.infoHash) {
      expect(f.app.db.inTransaction).toBe(false);
      expect(f.app.db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[ref.nativeId]]);
      expect(f.app.db.query("SELECT decision->>'$.effects[0].action.kind' FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL ORDER BY id DESC LIMIT 1").values()).toEqual([["resume-transfer"]]);
    }
    await originalResume(ref);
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
      await expect(f.app.tick()).rejects.toThrow(/Client or destination changed|ENOENT/);
      expect(reads).toEqual([]);
      expect(holds()).toEqual(prior);
      f.app.repo.settings.updateSettings(settings);
      f.app.due(job);
    }
    await expect(f.app.tick()).rejects.toThrow(media === "tv" ? "Client unavailable" : "Transfer identity or destination mismatch");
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
    const decisions = f.app.db.query(`SELECT r.value->>'$.reason' FROM lifecycle_engine_events e,
      json_each(e.decision,'$.reasons') r WHERE acquisition_id=? AND r.value->>'$.reason' IN ('preferred','oversize')
      ORDER BY e.turn,r.key`).values(acquisitionId).flat();
    expect(decisions).toEqual(replace ? ["preferred","oversize","preferred"] : ["preferred"]);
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
    for (let n=0;n<8 && f.app.operation(job).status!=="cancelled";n++) {
      f.app.due(job);
      expect(await f.app.tick()).toBe(true);
    }
    expect(f.reopen().operation(job).status).toBe("cancelled");
    expect(reads).toEqual([identity.infoHash, identity.infoHash]);
    settled();
    expect(sends).toEqual([identity.infoHash]);
    expect(stats).toMatchObject({ searches: 1, probes: 0, scans: 0 });
  }
  expect(downloads.get(identity.infoHash)?.resumed).toBe(outcome === "eligible");
  expect(stats).toMatchObject({ removals: 0, quiesces: 0, rechecks: 0 });
}

async function interruptedPublication(ambiguous: boolean) {
  using f=fixture();
  const {services,stats}=f.movie;
  using ports=videoProviders({movie:services});
  f.movie.addOffer("original",1920);
  const params={tmdbId:fixtureMovie.tmdbId};
  type Result={request:{id:number;acquisition:{id:number}}};
  const {request}=await f.app.rpc<Result>("movies.request",params);
  const job=f.app.repo.jobs.acquisitionReceipt("movie:"+request.acquisition.id);
  const seen:string[]=[];
  services.library.verify=async (_movie,paths)=>{
    seen.push(paths[0]!);
    if (seen.length===1) f.loseReply(job);
    if (ambiguous) throw Error("Publisher receipt unavailable");
    return true;
  };
  await f.app.tick();
  f.app.repo.operations.signalTransfers();
  const saved=await f.interrupted(job);
  const pending=()=>f.app.db.query(`SELECT decision->'$.effects[0]' FROM lifecycle_engine_events
    WHERE acquisition_id=? ORDER BY turn DESC LIMIT 1`).values(saved.id.slice("acquisition:".length));
  const grant=pending();
  expect(JSON.parse(String(grant[0]![0])).action.kind).toBe("publish");
  const joined=await f.app.rpc<Result>("movies.request",params,"second");
  expect(joined.request.acquisition.id).toBe(request.acquisition.id);
  await f.app.rpc("requests.withdraw",{requestId:request.id});
  f.app.due(job);
  if (ambiguous) {
    await expect(f.app.tick()).rejects.toThrow("Publisher receipt unavailable");
    f.reopen();
    expect(pending()).toEqual(grant);
    expect(f.app.db.query("SELECT 1 FROM lifecycle_publications WHERE status='active'").all()).toEqual([]);
  } else {
    expect(await f.app.tick()).toBe(true);
    expect(f.reopen().operation(job).status).toBe("done");
    const result=await f.app.rpc<{request:{available:boolean}}>("requests.get",{requestId:joined.request.id},"second");
    expect(result.request.available).toBe(true);
    expect(f.app.db.query(`SELECT event->>'$.receipt.result.notice.actor' FROM lifecycle_engine_events
      WHERE event->>'$.receipt.result.kind'='delivered'`).values()).toEqual([[String(f.users[1])]]);
  }
  expect(seen).toEqual([expect.any(String),seen[0]!]);
  expect(stats).toMatchObject({searches:1,snatches:1,scans:1,removals:0});
}

async function interruptedRemoval(ambiguous: boolean) {
  const s=await retirementFixture();
  try {
    const original=s.record()!;
    s.loseAck();
    await s.sweep("books");
    expect(s.removeCount()).toBe(1);
    expect(s.record()).toBeNull();
    expect(()=>assertTorrentDatabaseWritable(s.db,s.ref)).toThrow("retiring");
    const reads=s.readCount();
    using db=openDatabase(s.db.filename);
    const repo=testStores(db);
    if (ambiguous) s.setRecord({...original,id:original.id+100});
    await s.sweep("books",{db,repo});
    expect(s.readCount()).toBeGreaterThan(reads);
    expect(s.removeCount()).toBe(1);
    if (ambiguous) {
      expect(s.record()?.id).toBe(original.id+100);
      expect(()=>assertTorrentDatabaseWritable(db,s.ref)).toThrow("retiring");
    } else expect(repo.registrations.review(s.ref).status).toBe("retired");
    expect(readFileSync(s.retainedFile,"utf8")).toBe("seed data must survive");
  } finally { await s.close(); }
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
