import { forBookAdmission } from "../fixtures/inputs";
import { rpcContext, rpcToken, type RpcOptions } from "../fixtures/rpc";
import { expect, test } from "bun:test";
import { join, resolve } from "node:path";
import { readFileSync } from "node:fs";
import { admitBookFormats } from "../../src/library/service";
import { moviesRouter, movieRequestsRouter } from "../../src/rpc/movies-router";
import { tvRouter } from "../../src/rpc/tv-router";
import { itemsRouter } from "../../src/rpc/items-router";
import type { DownloadLocation, TorrentSnapshot } from "../../src/media/torrent-client";
import { addEdition, fixture } from "../fixtures/pressure";
import { fixture as wholeSeason } from "../fixtures/whole-season";
import { bookProviders, bookTorrent } from "../fixtures/book-providers";
import { bookClient, journeyClient } from "../fixtures/journeys";
import { acquiredRecording } from "./application-pressure";
import { orderedAudio, recording, tone } from "../fixtures/ordered-journey";
import { albumOffers } from "../fixtures/album-family/lifecycle";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";
import { worker } from "./lifecycle-probes";
import { active as sources, dispatchUntil as until, prepareUpgrade, type Family } from "./upgrade";

type Host = Awaited<ReturnType<typeof fixture>>;
const families = ["book","movie","TV pack","synthetic album"] as const;

function caller(f: Host, user: number, options: RpcOptions = {}) {
  return rpcContext(f.repo, rpcToken(f.repo, user), options);
}

const active = (f:Host) => f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values().flat();
const owners = (f:Host,item:string) => f.db.query("SELECT user_id FROM lifecycle_demands WHERE item_id=? AND withdrawn_at IS NULL ORDER BY user_id").values(item).flat();

function season(f:Host) {
  const root = f.settings.tv.managedRoot = join(f.root,"tv");
  f.settings.tv.plexViewPath = "/fixture/tv";
  f.repo.settings.updateSettings(f.settings);
  const catalog = fixtureTvCatalog();
  const entry = catalog.entry();
  const keys = ["tvdb:7001","tvdb:7002"];
  entry.episodes = entry.episodes.filter(e=>keys.includes(e.key)).map(e=>({...e,airDate:"2020-01-01"}));
  catalog.setEntry(entry);
  const routes = tvRouter.routes;
  const tv = fixtureServices(root, undefined, entry);
  const request = async (user: number) => (await caller(f, user, { providers: { tv: catalog } })
    .execute(routes.request, { tmdbId: 70, seasonNumbers: [1] })).request;
  return {keys,tv,request,routes,services:{tvServices:tv.services}};
}

function reservedOwner(f:Host,item:string) {
  const owners = f.db.query<{ id:string },[string]>(`
    SELECT acquisition_id AS id FROM lifecycle_acquisition_items WHERE reserved=1 AND item_id=?`).all(item);
  expect(owners).toHaveLength(1);
  return owners[0]!.id;
}

async function start(f:Host,family:Family) {
  const user = f.user.id;
  const noop = ()=>{};
  switch (family) {
    case "book": {
      const root=f.settings.libraryRoot=join(f.root,"books");
      f.repo.settings.updateSettings(f.settings);
      const bytes=Buffer.from("%PDF-1.4\nPiranesi");
      const source=bookTorrent("Piranesi Susanna Clarke English PDF","Piranesi.pdf",bytes);
      const bookId=f.repo.catalog.createBook({title:"Piranesi",author:"Susanna Clarke",addedByUserId:user}).id;
      const client=bookClient(root,{[source.infoHash]:bytes});
      const ports=bookProviders(client,()=>[source]).ports();
      const services={bookTorrentClient:client};
      const request = () => admitBookFormats(forBookAdmission(f.repo),bookId,["ebook"]).acquisitionId;
      const acquisitionId = request();
      return {acquisitionId,services,items:["ebook:"+bookId],[Symbol.dispose]:()=>ports.mockRestore(),
        async join(other:number) {
          f.repo.catalog.recordRequest(bookId,other);
          expect(request()).toBe(acquisitionId);
        },
        async withdraw() { expect(f.repo.catalog.withdrawRequest(bookId,user)).toBe(true); }};
    }
    case "movie": {
      const movie = createFixtureMovieServices(f.settings.movies.managedRoot);
      movie.addOffer("film",1920);
      const services = {movieServices:movie.services};
      const request = async (id: number) => (await caller(f, id, services)
        .execute(moviesRouter.routes.request, { tmdbId: fixtureMovie.tmdbId })).request;
      const first = await request(user);
      return {acquisitionId:reservedOwner(f,"movie:"+first.targetId),services,items:["movie:"+first.targetId],[Symbol.dispose]:noop,
        join:request,withdraw:()=>caller(f, user).execute(movieRequestsRouter.routes.withdraw, {requestId:first.id})};
    }
    case "TV pack": {
      const {tv,keys,request,routes,services} = season(f);
      tv.addPack("season",keys);
      const first = await request(user);
      return {acquisitionId:reservedOwner(f,"tv:"+first.targetId+":"+f.repo.tv.wantedEpisodeIds(first.requestId)[0]),services,[Symbol.dispose]:noop,
        items:f.repo.tv.wantedEpisodeIds(first.requestId).map(id=>"tv:"+first.targetId+":"+id),
        join:request,withdraw:()=>caller(f, user).execute(routes.withdraw, {requestId:first.requestId})};
    }
    case "synthetic album": {
      const disc = recording(f);
      const first = await disc.request();
      const ports=disc.io.ports();
      return {acquisitionId:first.acquisitionId,services:disc.services,items:disc.items,[Symbol.dispose]:()=>ports.mockRestore(),
        join:disc.request,withdraw:()=>disc.rpc().execute(itemsRouter.routes.withdraw, {requestId:first.requestId})};
    }
  }
}

test("a lost start reply can admit another reader without adding or starting the torrent twice",async()=>{
  await using f = await fixture();
  using work = await start(f,"book");
  if (!("bookTorrentClient" in work.services)) throw Error("Missing book client");
  const client = work.services.bookTorrentClient;
  const add = client.ensureAdded.bind(client);
  const resume = client.resume.bind(client);
  let adds = 0, starts = 0;
  client.ensureAdded = async input=>{ adds++; return add(input); };
  client.resume = async ref=>{
    starts++;
    expect(f.db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[ref.nativeId]]);
    await resume(ref);
    throw Error("Lost start reply");
  };
  await expect(until(f,work.services,()=>false)).rejects.toThrow("Lost start reply");
  await f.reopen();
  const other = f.repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other",isAdmin:false});
  await work.join(other.id);
  await until(f,work.services,()=>active(f).length===1);
  expect(active(f)).toEqual(work.items);
  expect(owners(f,work.items[0]!)).toEqual([f.user.id,other.id]);
  expect([adds,starts]).toEqual([1,1]);
});

for (const family of families) for (const shared of [true,false]) test(family + (shared
  ? ": join during add and withdraw the first requester before reconciliation"
  : ": settle a lost add after final withdrawal without publishing"),async()=>{
  await using f = await fixture();
  using work = await start(f,family);
  const {acquisitionId,services,items} = work;
  expect(acquisitionId).toBeString();
  expect(items.length).toBeGreaterThan(0);
  const other = f.repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other",isAdmin:false});
  const client = journeyClient(services);
  const add = client.ensureAdded.bind(client);
  const sent:string[] = [];
  let destination:DownloadLocation | undefined;
  const holds = () => f.db.query(`
    WITH latest AS (SELECT decision->'$.effects[0]' AS effect FROM lifecycle_engine_events
      WHERE acquisition_id=? ORDER BY turn DESC LIMIT 1)
    SELECT coalesce(effect->>'$.action.original',effect->>'$.id') FROM latest
    WHERE effect->>'$.action.kind' IN ('add','reconcile')`).values(acquisitionId);
  client.ensureAdded = async input=>{
    destination = {...input.location};
    const ref = await add(input);
    sent.push(ref.nativeId);
    expect(holds()).toHaveLength(1);
    if (shared) {
      await work.join(other.id);
      for (const item of items) expect(owners(f,item)).toEqual([f.user.id,other.id]);
    }
    throw Error("Reply lost after admission");
  };
  await expect(until(f,services,()=>false)).rejects.toThrow("Reply lost after admission");
  const pending = holds();
  expect(pending).toHaveLength(1);
  const operation = "acquisition:"+acquisitionId;
  expect(f.repo.operations.get(operation)?.kind).toBe("acquisition");
  await work.withdraw();
  await f.reopen();
  expect(holds()).toEqual(pending);
  expect(active(f)).toEqual([]);
  for (const item of items) expect(owners(f,item)).toEqual(shared?[other.id]:[]);
  const inspected:string[] = [];
  const inspect = client.inspect.bind(client);
  client.inspect = async (ref,files)=>{inspected.push(ref.nativeId);return inspect(ref,files);};
  await until(f,services,()=>!holds().length && (!shared || active(f).length===items.length));
  await f.reopen();
  expect(sent).toHaveLength(1);
  expect(inspected).toContain(sent[0]!);
  expect(holds()).toEqual([]);
  const transfer = f.db.query<{client_id:string;native_id:string;location_json:string},[]>(
    "SELECT client_id,native_id,location_json FROM lifecycle_transfers").all();
  expect(transfer).toHaveLength(1);
  expect(transfer[0]).toMatchObject({client_id:client.id,native_id:sent[0]!});
  expect(JSON.parse(transfer[0]!.location_json)).toEqual(destination);
  expect(f.repo.operations.get(operation)?.input_json).toBe(JSON.stringify({acquisitionId}));
  expect(active(f)).toEqual(shared?[...items].sort():[]);
  for (const item of items) expect(owners(f,item)).toEqual(shared?[other.id]:[]);
  if (shared) {
    expect(f.db.query(`SELECT p.item_id,t.native_id FROM lifecycle_publications p
      JOIN lifecycle_version_origins o USING(version_id) JOIN lifecycle_transfers t ON t.id=o.transfer_id
      WHERE p.status='active' ORDER BY p.item_id`).values()).toEqual([...items].sort().map(item=>[item,sent[0]]));
  } else {
    expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toEqual([]);
    expect(f.repo.operations.get(operation)?.status).toBe("cancelled");
  }
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
},15000);

for (const family of families) test(family+": recover an upgrade interrupted at durable job acknowledgement",async()=>{
  await using f = await fixture();
  const {before,subjects,app,sends,verify,upgrade} = await prepareUpgrade(f,family);
  await expect(worker(f.root,"lose-upgrade-completion")).rejects.toThrow("Lost upgrade completion");
  expect(sends()).toHaveLength(1);
  const run="acquisition:"+upgrade().id;
  expect(f.repo.operations.get(run)?.status).not.toBe("done");
  const pending=sources(f);
  expect(pending.map(row=>row.item_id)).toEqual(before.map(row=>row.item_id));
  const changed=pending.filter((row,i)=>row.version_id!==before[i]!.version_id);
  expect([0,subjects.length]).toContain(changed.length);
  f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
  await app.run();
  verify();
  if (changed.length) expect(sources(f)).toEqual(pending);
},30000);

for (const family of ["book","synthetic album"]) test(family+": reconcile the second part and wait for the first before publishing",async()=>{
  await using f = await fixture();
  const bytes = [tone(1),tone(2)];
  const parts = albumOffers.map((album,i)=>{
    const name = "Piranesi Susanna Clarke GraphicAudio Part "+(i+1)+" of 2";
    const offer = family==="book" ? {title:name+" M4B",path:name+".m4b"} : album;
    return bookTorrent(offer.title,offer.path,bytes[i]!);
  });
  const hashes = parts.map(p=>p.infoHash);
  const audio = orderedAudio(f,()=>[...parts].reverse());
  const {root,contents} = audio;
  using ports = audio.io.ports();
  hashes.forEach((hash,i)=>contents[hash]=bytes[i]!);
  const bookId = family==="book" ? f.repo.catalog.createBook({title:"Piranesi",author:"Susanna Clarke",addedByUserId:f.user.id}).id : undefined;
  const items = bookId ? ["audio:"+bookId] : audio.items;
  const services = bookId ? {bookTorrentClient:audio.client} : audio.services;
  const acquisitionId = bookId ? admitBookFormats(forBookAdmission(f.repo),bookId,["audio"]).acquisitionId! :
    (await audio.request()).acquisitionId!;
  const client = journeyClient(services);
  const add = client.ensureAdded.bind(client), inspect = client.inspect.bind(client);
  const sends:string[] = [];
  let holdFirst = true, secondReady = false;
  client.ensureAdded = async input=>{
    const ref = await add(input);
    sends.push(ref.nativeId);
    if (sends.length===2) throw Error("Lost second part");
    return ref;
  };
  function progress(row:TorrentSnapshot):TorrentSnapshot {
    const {ref} = row;
    if (ref.nativeId===hashes[1] && row.complete) secondReady = true;
    if (holdFirst && ref.nativeId===hashes[0] && row.complete)
      return {...row,state:"downloading",complete:false,bytesDone:1};
    return row;
  }
  // The mock mutates its snapshot on resume. A daemon reply is a point-in-time observation.
  client.inspect = async (ref,files)=>progress({...await inspect(ref,files)});
  const pending = () => f.db.query(`WITH latest AS (
    SELECT decision->'$.effects[0].action' AS action FROM lifecycle_engine_events
    WHERE acquisition_id=? ORDER BY turn DESC LIMIT 1)
    SELECT action->>'$.expected.revision' FROM latest WHERE action->>'$.kind' IN ('add','reconcile')`).values(acquisitionId);
  const registered=()=>f.db.query("SELECT native_id FROM lifecycle_transfers ORDER BY id").values().flat();
  await expect(until(f,services,()=>false)).rejects.toThrow("Lost second part");
  expect(sends).toEqual(hashes);
  expect(pending()).toEqual([[hashes[1]]]);
  expect(registered()).toEqual([hashes[0]]);
  const run = "acquisition:"+acquisitionId;
  await f.reopen();
  expect(pending()).toEqual([[hashes[1]]]);
  expect(registered()).toEqual([hashes[0]]);
  await until(f,services,()=>secondReady && f.repo.operations.get(run)?.status==="waiting");
  expect(pending()).toEqual([]);
  expect(registered().sort()).toEqual([...hashes].sort());
  expect(active(f)).toEqual([]);
  expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toEqual([]);
  if (bookId) expect(f.repo.assets.editions(bookId).audio).toBeFalsy();
  await f.reopen();
  holdFirst = false;
  await until(f,services,()=>f.repo.operations.get(run)?.status==="done");
  await f.reopen();
  expect(f.repo.operations.get(run)?.input_json).toBe(JSON.stringify({acquisitionId}));
  expect(sends).toEqual(hashes);
  expect(active(f)).toEqual([...items].sort());
  expect(f.db.query("SELECT count(DISTINCT version_id) FROM lifecycle_publications WHERE status='active'").values()).toEqual([[1]]);
  const origins = f.db.query<{item_id:string;native_id:string;path:string},[]>(`SELECT s.item_id,t.native_id,f.path
    FROM lifecycle_file_sources s JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
    JOIN lifecycle_files f ON f.id=s.file_id JOIN lifecycle_transfers t ON t.id=o.transfer_id
    JOIN lifecycle_publications p ON p.item_id=s.item_id AND p.version_id=s.version_id AND p.status='active'
    JOIN lifecycle_version_files v ON v.version_id=s.version_id AND v.item_id=s.item_id AND v.file_id=s.file_id
    ORDER BY v.sequence`).all();
  expect(origins.map(row=>row.native_id)).toEqual(hashes);
  expect(origins.map(row=>row.item_id)).toEqual(hashes.map((_,i)=>items[i]??items[0]));
  expect(origins.map(row=>readFileSync(resolve(root,row.path)))).toEqual(bytes.map(b=>Buffer.from(b)));
},15000);

const partial = ": keep incomplete coverage pending and expose only verified items";

test("TV pack"+partial,async()=>{
  await using f = await fixture();
  const {tv,keys,request,services,routes} = season(f);
  const first = tv.addRelease("first",[keys[0]!]);
  const {targetId,requestId} = await request(f.user.id);
  const sent:string[] = [];
  const add = tv.services.client.ensureAdded;
  tv.services.client.ensureAdded = async input=>{
    const ref = await add(input);
    sent.push(ref.nativeId);
    return ref;
  };
  await until(f,services,()=>active(f).length===1);
  await f.reopen();
  const visible = async ()=> (await caller(f, f.user.id).execute(routes.myRequest, {requestId})).request;
  expect(await visible()).toMatchObject({requestedEpisodes:2,availableEpisodes:1});
  expect(f.repo.tv.missingEpisodes(requestId).map(ep=>ep.key)).toEqual([keys[1]!]);
  const retained = f.db.query("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'").values();
  const second = tv.addRelease("second",[keys[1]!]);
  f.repo.jobs.admit({ kind: "tv", requestId, reason: "initial", seasons: true });
  await until(f,services,()=>active(f).length===2);
  expect(f.repo.tv.activeEpisodes(targetId)).toHaveLength(2);
  expect(await visible()).toMatchObject({requestedEpisodes:2,availableEpisodes:2});
  expect(f.db.query("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'").values()).toContainEqual(retained[0]!);
  expect(sent).toEqual([first.infoHash!,second.infoHash!]);
});

test("synthetic album"+partial,async()=>{
  await using f = await fixture();
  const last=albumOffers[1]!;
  const bytes=tone(2);
  const offer=bookTorrent(last.title,last.path,bytes);
  const disc=orderedAudio(f,()=>[offer]);
  disc.contents[offer.infoHash]=bytes;
  using ports=disc.io.ports();
  const {acquisitionId}=await disc.request();
  await until(f,disc.services,()=>f.repo.operations.get("acquisition:"+acquisitionId)?.status==="waiting");
  await f.reopen();
  expect(active(f)).toEqual([]);
  expect(owners(f,disc.items[0]!)).toEqual([f.user.id]);
  expect(disc.io.searches).toBeGreaterThan(0);
  expect(f.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);
});

test("book"+partial,async()=>{
  await using f = await fixture();
  const root=f.settings.libraryRoot=join(f.root,"books");
  f.repo.settings.updateSettings(f.settings);
  const bytes=Buffer.from("%PDF-1.4\nPiranesi");
  const source=bookTorrent("Piranesi Susanna Clarke English PDF","Piranesi.pdf",bytes);
  const bookId=f.repo.catalog.createBook({title:"Piranesi",author:"Susanna Clarke",addedByUserId:f.user.id}).id;
  const client=bookClient(root,{[source.infoHash]:bytes});
  const io=bookProviders(client,()=>[source]);
  using ports=io.ports();
  const acquisitions = admitBookFormats(forBookAdmission(f.repo),bookId,["ebook","audio"]).acquisitionIds;
  expect(new Set(acquisitions).size).toBe(2);
  const audio="acquisition:"+reservedOwner(f,"audio:"+bookId);
  await until(f,{bookTorrentClient:client},()=>!!f.repo.assets.editions(bookId).ebook && f.repo.operations.get(audio)?.status==="waiting");
  const original=f.repo.assets.editions(bookId).ebook!.manifestation.id;
  await f.reopen();
  expect(active(f)).toEqual(["ebook:"+bookId]);
  expect(owners(f,"audio:"+bookId)).toEqual([f.user.id]);
  expect(f.repo.assets.editions(bookId).ebook!.manifestation.id).toBe(original);
  expect(f.db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[source.infoHash]]);
});

// Start from owned holdings, not an artificial removal plan. The real collector
// must audit the disk and any external seed before it can reserve the files.
for (const family of families) test(family+": reconcile interrupted disk cleanup without losing demand or seed bytes",async()=>{
  await using f = await fixture();
  await using tv = family==="TV pack" ? await wholeSeason({},f) : undefined;
  if (tv) tv.adapters.observeDisk = f.adapters.observeDisk;
  const book = family==="book" ? await addEdition(f) : undefined;
  const movie = family==="movie" ? await f.add(42) : undefined;
  const acquired = family==="synthetic album" ? await acquiredRecording(f,true) : undefined;
  const files = tv?.files ?? (movie ? [movie] : acquired ? [{canonical:acquired.canonical.path,seed:acquired.seed}] : [{canonical:book!.file,seed:null}]);
  const seeds = files.flatMap(file=>file.seed ? [{path:file.seed,bytes:readFileSync(file.seed)}] : []);
  const claims = ()=>f.db.query("SELECT id,user_id,item_id FROM lifecycle_demands WHERE withdrawn_at IS NULL ORDER BY id,item_id").values();
  const before = claims();
  expect(before.length).toBeGreaterThan(0);
  const journal = ()=>f.db.query<{id:string;result_json:string|null},[]>("SELECT id,result_json FROM lifecycle_evictions").all();
  const services = {retentionAdapters:f.adapters,tvRetentionAdapters:tv?.adapters,lifecycleReaders:acquired?.services.lifecycleReaders};
  const job = f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
  const interrupted = (step:string)=>{ if (step==="file-unlinked") throw Error("Interrupted cleanup"); };
  f.adapters.afterCheckpoint = interrupted;
  if (tv) tv.adapters.afterCheckpoint = interrupted;
  await expect(until(f,services,()=>f.repo.jobs.getJobStatus(job.id)==="succeeded")).rejects.toThrow("Interrupted cleanup");
  const intent = journal();
  expect(intent).toEqual([{id:expect.any(String),result_json:null}]);
  expect((await Promise.all(files.map(file=>Bun.file(file.canonical).exists()))).includes(false)).toBe(true);
  delete f.adapters.afterCheckpoint;
  if (tv) delete tv.adapters.afterCheckpoint;
  await f.reopen();
  expect(journal()).toEqual(intent);
  f.repo.jobs.retry(job.id);
  await until(f,services,()=>f.repo.jobs.getJobStatus(job.id)==="succeeded");
  await f.reopen();
  expect(journal()).toEqual([{id:intent[0]!.id,result_json:expect.any(String)}]);
  const receipt = JSON.parse(journal()[0]!.result_json!);
  expect(receipt.diskBefore.device).toBeTruthy();
  expect(receipt.diskAfter.device).toBe(receipt.diskBefore.device);
  expect(receipt.observedAvailableDeltaBytes).toBe(receipt.diskAfter.availableBytes-receipt.diskBefore.availableBytes);
  expect(claims()).toEqual(before);
  expect(active(f)).toEqual([]);
  for (const file of files) expect(await Bun.file(file.canonical).exists()).toBe(false);
  for (const seed of seeds) expect(readFileSync(seed.path)).toEqual(seed.bytes);
  if (acquired) {
    const {client,ref,version,items} = acquired;
    for (const id of items) expect(f.repo.itemJobs.store.usage(id,version).days).toBe(1);
    expect(client.adds).toEqual([ref.nativeId]);
    expect(client.controls).toEqual([]);
    expect(await client.inspect(ref)).toMatchObject({ref,complete:true});
    expect(f.db.query("SELECT client_id,native_id FROM lifecycle_transfers").values()).toEqual([[ref.clientId,ref.nativeId]]);
  } else if (family!=="book") {
    expect(seeds).toHaveLength(files.length);
    expect(new Set(tv?.rpcCalls ?? f.rpcCalls)).toEqual(new Set(["torrent-get"]));
  }
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
},15000);
