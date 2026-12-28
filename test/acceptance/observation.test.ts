import { videoClock } from "../fixtures/video-providers";
import { expect, spyOn, test, setSystemTime } from "bun:test";
import { rename } from "node:fs/promises";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";
import { calls, external } from "../architecture/lifecycle-client";
import { worker } from "../architecture/lifecycle-probes";
import * as lifecycle from "../../src/worker/lifecycle/providers";

test("a stalled download survives outages and aliases, then finishes or yields to a reviewed backup", async () => {
  for (const backup of [false,true]) {
    const s = await movieLibrary();
    try {
      using ports = s.providers();
      using clock = videoClock(s.db);
      const first = s.fixture.addOffer("original",1920,true);
      const {services,stats} = s.fixture;
      const run = "acquisition:movie:" + s.enqueue().id;
      let online = true;
      const turn = async () => {
        using db = openDatabase(join(s.root,"app.sqlite"));
        const repo = testStores(db);
        clock.advance(db);
        expect(await operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings(),
          downloadNetworkAvailable:async()=>online})()).toBe(true);
        expect(repo.operations.get(run)?.failures).toBe(0);
      };
      await turn();
      const original = s.fixture.downloads.get(first.infoHash!)!;
      const alias = s.fixture.addOffer("mirror",1920);
      alias.infoHash = first.infoHash;
      online = false;
      original.polls += 600;
      await turn();
      expect(stats.searches).toBe(1);
      online = true;
      await turn();
      original.polls += 600;
      await turn();
      expect(s.repo.operations.get(run)).toMatchObject({status:"waiting",stage:"run"});
      expect(s.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
      expect(original.resumed).toBe(true);
      expect(stats).toMatchObject({quiesces:0,snatches:1,removals:0});

      const search = services.search;
      let requests = 0;
      services.search = async () => {
        requests++;
        return {offers:[],warnings:[],deferred:[{provider:"fixture",retryAt:new Date(Date.now()+3600_000).toISOString()}]};
      };
      original.polls += 600;
      await turn();
      original.polls += 600;
      await turn();
      expect(requests).toBe(1);
      services.search = search;
      if (backup) {
        s.fixture.addOffer("alternative",1280);
        original.polls += 3600;
        await turn();
        expect(stats.quiesces).toBe(1);
      } else {
        s.fixture.addOffer("original",1920,false);
      }
      await turn();
      expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(0);
      expect(stats.snatches).toBe(backup ? 2 : 1);
      expect(stats.removals).toBe(0);
    } finally { await s.close(); }
  }
});

test("full storage before and after torrent admission preserves the same selected release", async () => {
  await using f = await fixture();
  const app = await scenario(f,"storage-after-admission");
  const {repo,settings,db} = f;
  const title = "A Fixture Film 2024 1080p WEB";
  await app.present([{media:"movie",title,path:title+".mkv",file:"video.mkv"}]);
  const minimum = settings.retention.minimumFreeBytes;
  settings.retention.minimumFreeBytes = Number.MAX_SAFE_INTEGER;
  repo.settings.updateSettings(settings);
  const {request} = await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  const state = () => app.sql("SELECT status,failures FROM operations WHERE kind='acquisition'");
  const deadline = () => db.query<{due_ms:number},[]>(
    "SELECT due_ms FROM operations WHERE kind='acquisition'"
  ).get()!.due_ms;
  await app.run();
  await app.run();
  expect(state()).toEqual([["waiting",0]]);
  expect(app.count("add-request")).toBe(0);
  expect(app.count("search")).toBe(1);
  expect(app.sql("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'")).toEqual([]);
  const before = deadline();
  await worker(f.root,"finish",before + 1);
  expect(deadline()).toBeGreaterThan(before + 1);
  expect(state()).toEqual([["waiting",0]]);
  expect(app.count("search")).toBe(1);
  expect(app.count("add-request")).toBe(0);
  expect(app.sql("SELECT 1 FROM lifecycle_engine_events WHERE event->>'$.receipt.result.kind'='measured'")).toEqual([[1]]);
  settings.retention.minimumFreeBytes = minimum;
  repo.settings.updateSettings(settings);
  setSystemTime(deadline() + 1);
  try {
    using _external = external(f.root,"finish");
    const open = lifecycle.providers;
    using _ports = spyOn(lifecycle,"providers").mockImplementation((...args) => {
      const ports = open(...args);
      const add = ports.client.ensureAdded.bind(ports.client);
      ports.client.ensureAdded = async input => {
        await add(input);
        throw Object.assign(new Error("Cannot save response"),{code:"ENOSPC"});
      };
      return ports;
    });
    const tick = operationDispatcher(f.context);
    for (let i=0;i<10 && !app.count("accepted");i++) {
      if (!await tick()) break;
    }
  } finally { setSystemTime(); }
  expect(app.count("accepted")).toBe(1);
  expect(app.count("add-request")).toBe(1);
  expect(state()).toEqual([["waiting",0]]);
  await worker(f.root,"finish",deadline() + 1);
  expect(app.count("add-request")).toBe(1);
  expect(app.count("search")).toBe(1);
  expect(calls(f.root).filter(call=>call.kind==="accepted").map(call=>call.subject)).toEqual(
    calls(f.root).filter(call=>call.kind==="add-request").map(call=>call.subject),
  );
  expect(app.sql("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'")).toEqual([]);
  expect(repo.movies.target(request.targetId)?.active_version_id).toBeGreaterThan(0);
}, 30_000);

test("a missed wake during a move survives storage pressure, verification and worker restarts", async () => {
  const s = await movieLibrary();
  try {
    using ports = s.providers();
    using clock = videoClock(s.db);
    const offer = s.fixture.addOffer("only",1920);
    const acquisition = s.enqueue();
    const run = "acquisition:movie:" + acquisition.id;
    const {client} = s.fixture.services;
    expect(await operationDispatcher(s.context)()).toBe(true);
    const ref = s.fixture.downloads.get(offer.infoHash!)!.ref;
    const repoRegistration = () => s.repo.movies.torrent(ref.clientId,ref.nativeId);
    const finished = await client.inspect(ref);
    expect(finished.complete).toBe(true);
    const final = (await client.files(ref))[0]!.path;
    const partial = join(s.root,"incomplete");
    await rename(final,partial);
    let seen = finished;
    client.inspect = async requested => {
      expect(requested).toEqual(ref);
      return {...seen};
    };
    const turn = async () => {
      // No event is sent. Only the timer can resume the worker.
      using db = openDatabase(join(s.root,"app.sqlite"));
      const repo = testStores(db);
      clock.advance(db);
      expect(await operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings(),
        downloadNetworkAvailable:async()=>true})()).toBe(true);
      return repo.operations.get(run)!;
    };
    for (const state of ["downloading","inactive","checking"] as const) {
      seen = {...finished,state,errorKind:state === "inactive" ? "storage" : null,
        observedAt:new Date(Date.parse(seen.observedAt)+86_400_000).toISOString()};
      const op = await turn();
      expect(op).toMatchObject({stage:"run",status:"waiting",failures:0});
      expect(JSON.parse(op.state_json!)).toMatchObject({wake:"transfer-poll"});
      const registered = repoRegistration()!;
      expect(registered).toMatchObject({client_id:ref.clientId,native_id:ref.nativeId});
      expect(JSON.parse(registered.location_json)).toEqual(finished.location);
      expect(s.repo.movies.importedVersion(acquisition.id)).toBeNull();
    }
    await rename(partial,final);
    seen = {...finished,observedAt:seen.observedAt};
    await turn();
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(0);
    expect(s.fixture.stats).toMatchObject({snatches:1,removals:0});
  } finally { await s.close(); }
});
