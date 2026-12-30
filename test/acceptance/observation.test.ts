import { movieVersionFor } from "../fixtures/video-state";
import { videoClock } from "../fixtures/video-providers";
import { expect, spyOn, test, setSystemTime } from "bun:test";
import { randomUUID } from "node:crypto";
import { forRecoveryService } from "../fixtures/inputs";
import { RecoveryService } from "../../src/media/recovery";
import { promises as fs, constants } from "node:fs";
import { lstat, readFile, realpath, rename, unlink, writeFile } from "node:fs/promises";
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

test("the default worker checks connectivity only at recovery and grants a fresh window after reconnect",async()=>{
  const s=await movieLibrary();
  try {
    using ports=s.providers();
    using clock=videoClock(s.db);
    let online=false;
    const probe=spyOn(globalThis,"fetch").mockImplementation((async (_url,options)=>{
      if (options?.method!=="HEAD" || !online) throw Error("offline");
      return new Response(null,{status:403});
    }) as typeof fetch);
    try {
      const first=s.fixture.addOffer("stuck",1920,true);
      s.enqueue();
      const turn=async()=>{
        using db=openDatabase(join(s.root,"app.sqlite"));
        const repo=testStores(db);
        clock.advance(db);
        expect(await operationDispatcher({...s.context,db:repo.db,getSettings:()=>repo.settings.ensureSettings()})()).toBe(true);
      };
      await turn();
      const original=s.fixture.downloads.get(first.infoHash!)!;
      s.fixture.addOffer("backup",1280);
      await turn();
      expect(probe).not.toHaveBeenCalled();
      original.polls+=600;
      await turn();
      expect(probe).toHaveBeenCalledTimes(2);
      expect(s.fixture.stats).toMatchObject({searches:1,snatches:1,quiesces:0});
      original.polls+=86400;
      online=true;
      await turn();
      expect(probe).toHaveBeenCalledTimes(4);
      original.polls+=590;
      await turn();
      expect(probe).toHaveBeenCalledTimes(4);
      expect(s.fixture.stats).toMatchObject({searches:1,snatches:1,quiesces:0});
      original.polls+=10;
      await turn();
      expect(probe).toHaveBeenCalledTimes(6);
      expect(s.fixture.stats).toMatchObject({searches:2,snatches:2,quiesces:1});
    } finally {probe.mockRestore();}
  } finally {await s.close();}
});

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

test("a different torrent finishes a stalled peer and both seed the same verified object after restart", async () => {
  for (const compatible of [true,false]) await rescue(compatible,false);
},15000);

test("without reflinks a replacement downloads privately and the rescued transfer can repair its link", async()=>{
  await rescue(true,true);
});

async function rescue(compatible:boolean,unsupported:boolean) {
  const s=await movieLibrary();
  try {
    using ports=s.providers();
    using clock=videoClock(s.db);
    const {fixture}=s;
    const {client}=fixture.services;
    const bytes=Buffer.alloc(5*16384,0x35);
    const saved=bytes.subarray(0,4*16384);
    const a=fixture.addOffer("first",1920,true,undefined,undefined,bytes);
    const original=a.infoHash!;
    const inspect=client.inspect.bind(client);
    const pathFor=(hash:string,name:string)=>join(s.root,"downloads",fixture.downloads.get(hash)!.location.relativePath,name+".mkv");
    let sealed=false, protectedA=false, checking=false, verified=false, seeding=false, partial="";
    let rechecked=0, resumed=0;
    Object.assign(client.capabilities,{canonicalDownloads:true,readOnlySeeding:true});
    client.inspect=async ref=>{
      const row=await inspect(ref);
      const first=ref.nativeId===original;
      const done=first ? verified : row.complete;
      return {...row,registrationDigest:"stable-"+ref.nativeId,
        ...(first && protectedA ? {state:checking?"checking" as const:seeding?"seeding" as const:"inactive" as const} : {}),
        seedOnly:first?protectedA:sealed,complete:done,downloadedEver:first?saved.length:row.complete?bytes.length:0,
        bytesDone:done?bytes.length:first?saved.length:0,uncheckedBytes:0,verifiedBytes:done?bytes.length:first?saved.length:0};
    };
    client.sealDownload=async(ref,guard)=>{
      expect(ref.nativeId).not.toBe(original);
      guard!(await client.inspect(ref));
      sealed=true;
    };
    client.protectDownload=async(ref,guard)=>{
      expect(ref.nativeId).toBe(original);
      expect(sealed).toBe(true);
      guard(await client.inspect(ref));
      protectedA=true;
    };
    client.recheck=async(ref,guard)=>{
      if (ref.nativeId!==original) return; // private clone verification on a CoW-capable filesystem
      expect(protectedA).toBe(true);
      guard!(await client.inspect(ref));
      expect((await lstat(partial)).isSymbolicLink()).toBe(true);
      expect((await readFile(partial)).equals(bytes)).toBe(true);
      rechecked++;
      checking=true;
    };
    client.resumeSeedOnly=async(ref,guard)=>{
      expect(ref.nativeId).toBe(original);
      expect(verified).toBe(true);
      guard!(await client.inspect(ref));
      seeding=true;
      resumed++;
    };
    const id=s.enqueue().id;
    const turn=async()=>{
      using db=openDatabase(join(s.root,"app.sqlite"));
      const repo=testStores(db);
      clock.advance(db);
      expect(await operationDispatcher({...s.context,db:repo.db,getSettings:()=>repo.settings.ensureSettings(),downloadNetworkAvailable:async()=>true})()).toBe(true);
      const run=repo.operations.get("acquisition:movie:"+id);
      expect(run?.failures,JSON.stringify(run)).toBe(0);
    };
    await turn();
    partial=pathFor(original,a.title);
    await writeFile(partial,saved,{flag:"wx"});
    const b=fixture.addOffer("other",1920,false,undefined,undefined,compatible?bytes:Buffer.alloc(bytes.length,0x43));
    expect(b.infoHash).not.toBe(original);
    fixture.downloads.get(original)!.polls+=610;
    if (unsupported) {
      const add=client.ensureAdded.bind(client);
      client.ensureAdded=async input=>{
        const directory=join(s.root,"downloads",input.location.relativePath);
        expect(await fs.readdir(directory)).toEqual([]);
        expect((await lstat(partial)).isFile()).toBe(true);
        expect(await readFile(partial)).toEqual(saved);
        return add(input);
      };
      using clone=spyOn(fs,"copyFile").mockRejectedValue(Object.assign(Error("No reflinks"),{code:"ENOTSUP"}));
      await turn();
      expect(clone).toHaveBeenCalledTimes(1);
      expect(clone.mock.calls[0]![2]).toBe(constants.COPYFILE_EXCL|constants.COPYFILE_FICLONE_FORCE);
    } else await turn();
    expect(fixture.stats.snatches).toBe(2);
    const second=pathFor(b.infoHash!,b.title);
    expect(await lstat(second).then(s=>s.isSymbolicLink()).catch(()=>false)).toBe(false);
    await turn();
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(0);
    expect(sealed).toBe(true);
    expect(resumed).toBe(0);
    const retained=()=>s.db.query("SELECT t.native_id, f.file_id FROM lifecycle_transfer_files f JOIN lifecycle_transfers t ON t.id=f.transfer_id").all();
    if (compatible) {
      expect(rechecked).toBe(1);
      expect(await realpath(partial)).toBe(await realpath(second));
      expect(retained()).toHaveLength(2);
      expect(new Set(retained().map(r=>(r as {file_id:string}).file_id)).size).toBe(1);
      checking=false;
      verified=true;
      await turn();
      expect(rechecked).toBe(1);
      expect(resumed).toBe(1);
      expect(seeding).toBe(true);
      if (unsupported) {
        const scan=async()=>{
          const job=s.repo.jobs.schedule({type:"torrent_stewardship_collect",maxAttempts:1});
          const tick=operationDispatcher({...s.context,stewardshipAdapters:{connection:null,retirement:{daemon:null}}});
          for (let i=0;i<6 && s.repo.jobs.getJobStatus(job.id)!=="succeeded";i++) await tick();
          expect(s.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
        };
        await unlink(partial);
        seeding=false;
        verified=false;
        await scan();
        expect(await realpath(partial)).toBe(await realpath(second));
        expect(rechecked).toBe(2);
        expect(resumed).toBe(1);
        checking=false;
        verified=true;
        await scan();
        expect(rechecked).toBe(2);
        expect(resumed).toBe(2);
        expect(fixture.stats.snatches).toBe(2);
      }
    } else {
      expect(rechecked).toBe(0);
      expect(protectedA).toBe(false);
      expect((await readFile(partial)).equals(saved)).toBe(true);
      expect(retained()).toHaveLength(1);
    }
    expect(fixture.stats.removals).toBe(0);
  } finally {await s.close();}
}

test("a sealed seed whose object was lost recovers from a verified peer without regaining writes", async () => {
  const s=await movieLibrary();
  try {
    using ports=s.providers();
    using clock=videoClock(s.db);
    const bytes=Buffer.alloc(16384,0x55);
    const a=s.fixture.addOffer("A",1920,false,undefined,undefined,bytes);
    const {client}=s.fixture.services;
    const inspect=client.inspect.bind(client);
    const sealed=new Set<string>();
    let lost=false, stopped=false, checked=false, started=false;
    Object.assign(client.capabilities,{canonicalDownloads:true,readOnlySeeding:true});
    client.inspect=async ref=>{
      const row=await inspect(ref);
      const failed=ref.nativeId===a.infoHash && lost;
      return {...row,seedOnly:sealed.has(ref.nativeId),uncheckedBytes:0,downloadedEver:row.bytesDone!,
        verifiedBytes:failed && !checked?0:row.bytesDone!,
        ...(failed && {state:started?"seeding" as const:"inactive" as const,complete:checked,
          errorKind:checked?null:"storage" as const})};
    };
    client.sealDownload=async(ref,guard)=>{
      guard!(await client.inspect(ref));
      sealed.add(ref.nativeId);
    };
    client.protectDownload=async(ref,guard)=>{
      expect(sealed.has(ref.nativeId)).toBe(true);
      guard(await client.inspect(ref));
      stopped=true;
    };
    client.recheck=async(ref,guard)=>{
      expect(stopped).toBe(true);
      guard!(await client.inspect(ref));
      checked=true;
    };
    client.resumeSeedOnly=async(ref,guard)=>{
      expect(checked).toBe(true);
      guard!(await client.inspect(ref));
      started=true;
    };
    const turn=async()=>{
      clock.advance();
      expect(await operationDispatcher(s.context)()).toBe(true);
    };
    s.enqueue();
    await turn();
    await turn();
    const first=join(s.root,"downloads",s.fixture.downloads.get(a.infoHash!)!.location.relativePath,a.title+".mkv");
    const old=await realpath(first);
    await unlink(old);
    lost=true;
    const b=s.fixture.addOffer("B",1280,false,undefined,undefined,bytes);
    const service=new RecoveryService(forRecoveryService(s.repo));
    const key={namespace:"movie-target" as const,id:String(s.request.targetId)};
    const preview=service.preview({targets:[key]}).resources[0]!;
    const result=service.recover({operationId:randomUUID(),targets:[{key,expectedRevision:preview.revision,action:"queue-acquisition"}]});
    const run="acquisition:"+result.results[0]!.acquisitionIds![0]!;
    for (let i=0;i<5 && s.repo.operations.get(run)?.status!=="done";i++) await turn();
    expect(s.repo.operations.get(run)?.status).toBe("done");
    expect(started).toBe(true);
    const second=join(s.root,"downloads",s.fixture.downloads.get(b.infoHash!)!.location.relativePath,b.title+".mkv");
    expect(await realpath(first)).toBe(await realpath(second));
    expect(await realpath(first)).not.toBe(old);
    expect(await readFile(first)).toEqual(bytes);
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.fixture.stats.removals).toBe(0);
  } finally {await s.close();}
},15000);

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
      expect(movieVersionFor(s.repo.movies, acquisition.id)).toBeNull();
    }
    await rename(partial,final);
    seen = {...finished,observedAt:seen.observedAt};
    await turn();
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(0);
    expect(s.fixture.stats).toMatchObject({snatches:1,removals:0});
  } finally { await s.close(); }
});
