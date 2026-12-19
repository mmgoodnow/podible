import { expect, test } from "bun:test";
import { join, resolve } from "node:path";
import { copyFileSync, lstatSync, readFileSync, renameSync, statSync } from "node:fs";
import { hashSessionToken } from "../../src/auth";
import { admitBookFormats } from "../../src/library/service";
import { executeMethod } from "../../src/rpc/framework";
import { moviesRouter, movieRequestsRouter } from "../../src/rpc/movies-router";
import { createTvRouter } from "../../src/rpc/tv-router";
import { itemsRouter } from "../../src/rpc/items-router";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { queueBookSelection } from "../../src/media/book-selection";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { queueTvSeasons } from "../../src/tv/acquisition-input";
import type { DownloadLocation, TorrentSnapshot } from "../../src/media/torrent-client";
import type { WorkerContext } from "../../src/worker/context";
import { addEdition, fixture } from "../fixtures/pressure";
import { fixture as wholeSeason } from "../fixtures/whole-season";
import { journeyClient } from "../fixtures/journeys";
import { album, albumClients, itemIds, tracks, offer } from "../fixtures/album";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";
import { FakeBookTorrentClient, bookTorrentMetainfo } from "../mocks/book-torrent";
import { startMockTorznab } from "../mocks/torznab";
import { model } from "../fixtures/model";
import { dispatchUntil as until, prepareUpgrade, type Family } from "./upgrade";

type Host = Awaited<ReturnType<typeof fixture>>;
type Ports = Partial<WorkerContext>;
const families = ["book","movie","TV pack","synthetic album"] as const;

function caller(f:Host, user:number) {
  const token = hashSessionToken(crypto.randomUUID());
  f.repo.identity.createSession(user,token,null,"browser");
  return {repo:f.repo,session:f.repo.identity.getSessionByTokenHash(token),
    startTime:Date.now(),request:new Request("http://localhost/rpc")};
}

const active = (f:Host) => f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values().flat();
const owners = (f:Host,item:string) => f.db.query("SELECT user_id FROM lifecycle_demands WHERE item_id=? AND withdrawn_at IS NULL ORDER BY user_id").values(item).flat();

function season(f:Host) {
  const root = f.settings.tv.managedRoot = join(f.root,"tv");
  f.settings.tv.plexViewPath = "/fixture/tv";
  f.repo.updateSettings(f.settings);
  const catalog = fixtureTvCatalog();
  const entry = catalog.entry();
  const keys = ["tvdb:7001","tvdb:7002"];
  entry.episodes = entry.episodes.filter(e=>keys.includes(e.key)).map(e=>({...e,airDate:"2020-01-01"}));
  catalog.setEntry(entry);
  const routes = createTvRouter(catalog).routes;
  const tv = fixtureServices(root);
  const request = async (user:number) => (await executeMethod(routes.request,caller(f,user),{tmdbId:70,seasonNumbers:[1]})).request;
  return {keys,tv,request,routes,services:{tvServices:tv.services}};
}

function books(f:Host) {
  const root = f.settings.libraryRoot = join(f.root,"books");
  const name = "Piranesi.pdf", bytes = Buffer.from("%PDF-1.4\nPiranesi");
  const torrent = bookTorrentMetainfo(name,bytes);
  const hash = infoHashFromTorrentBytes(torrent);
  const indexer = startMockTorznab({results:[{title:"Piranesi Susanna Clarke English PDF",torrentId:"pdf",size:bytes.length,infoHash:hash}],torrents:{pdf:torrent}});
  f.settings.torznab = [{name:"fixture",baseUrl:indexer.baseUrl,apiKey:"fixture"}];
  f.settings.agents.apiKey = "fixture";
  f.repo.updateSettings(f.settings);
  const bookId = f.repo.catalog.createBook({title:"Piranesi",author:"Susanna Clarke",addedByUserId:f.user.id}).id;
  const client = new FakeBookTorrentClient(root,{contents:{[hash]:{[name]:bytes}},completeAfterPolls:1});
  const provider = model([{primaryQuery:"Piranesi Susanna Clarke",alternateQuery:null},
    {selections:[{parts:[0]}],confidence:1,reason:"English PDF"},
    {selectedIndices:[0],confidence:1,reason:"One PDF"}]).provider;
  return {bookId,hash,bytes,services:{bookTorrentClient:client,modelProvider:provider},[Symbol.dispose]:indexer.stop};
}

async function start(f:Host,family:Family) {
  const user = f.user.id;
  const noop = ()=>{};
  switch (family) {
    case "book": {
      const book = books(f);
      const {bookId,services} = book;
      const request = () => admitBookFormats(f.repo,bookId,["ebook"]).jobId;
      const job = request();
      return {job,services,items:["ebook:"+bookId],[Symbol.dispose]:book[Symbol.dispose],
        async join(other:number) {
          f.repo.catalog.recordRequest(bookId,other);
          expect(request()).toBe(job);
        },
        async withdraw() { expect(f.repo.catalog.withdrawRequest(bookId,user)).toBe(true); }};
    }
    case "movie": {
      const movie = createFixtureMovieServices(f.settings.movies.managedRoot);
      movie.addOffer("film",1920);
      const services = {movieServices:movie.services};
      const request = async (id:number) => (await executeMethod(moviesRouter.routes.request,
        {...caller(f,id),...services},{tmdbId:fixtureMovie.tmdbId})).request;
      const first = await request(user);
      return {job:first.job!.id,services,items:["movie:"+first.targetId],[Symbol.dispose]:noop,
        join:request,withdraw:()=>executeMethod(movieRequestsRouter.routes.withdraw,caller(f,user),{requestId:first.id})};
    }
    case "TV pack": {
      const {tv,keys,request,routes,services} = season(f);
      tv.addPack("season",keys);
      const first = await request(user);
      return {job:first.acquisitions[0]!.jobId!,services,[Symbol.dispose]:noop,
        items:f.repo.tv.wantedEpisodeIds(first.requestId).map(id=>"tv:"+first.targetId+":"+id),
        join:request,withdraw:()=>executeMethod(routes.withdraw,caller(f,user),{requestId:first.requestId})};
    }
    case "synthetic album": {
      const disc = albumClients(f.root);
      const services = {itemServices:disc.services};
      const request = (id:number)=>executeMethod(itemsRouter.routes.request,{...caller(f,id),...services},album);
      const first = await request(user);
      return {job:first.jobId!,services,items:itemIds,[Symbol.dispose]:noop,
        join:request,withdraw:()=>executeMethod(itemsRouter.routes.withdraw,{...caller(f,user),...services},{requestId:first.requestId})};
    }
  }
}

for (const family of families) for (const shared of [true,false]) test(family + (shared
  ? ": join during add and withdraw the first requester before reconciliation"
  : ": settle a lost add after final withdrawal without publishing"),async()=>{
  await using f = await fixture();
  using work = await start(f,family);
  const {job,services,items} = work;
  expect(items.length).toBeGreaterThan(0);
  const other = f.repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other",isAdmin:false});
  const client = journeyClient(services);
  const add = client.ensureAdded.bind(client);
  const sent:string[] = [];
  let destination:DownloadLocation | undefined;
  const holds = ()=>f.repo.registrations.state({clientId:client.id,infoHash:sent[0]!}).users;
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
  const operation = f.repo.getJobExecution(job)!.run_id;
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
  expect(f.repo.getJobExecution(job)!.run_id).toBe(operation);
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
  const {job,services,items,nativeId,root,replacement} = await prepareUpgrade(f,family,false);
  const client = journeyClient(services);
  const add = client.ensureAdded.bind(client);
  const sends:string[] = [];
  client.ensureAdded = async input=>{
    const ref = await add(input);
    sends.push(ref.nativeId);
    return ref;
  };
  const run = f.repo.getJobExecution(job)!.run_id;
  const visible = ()=>f.db.query<{item_id:string;version_id:string;path:string},[]>(`
    SELECT p.item_id,p.version_id,f.path FROM lifecycle_publications p
    JOIN lifecycle_version_files v USING(version_id,item_id)
    JOIN lifecycle_files f ON f.id=v.file_id WHERE p.status='active' ORDER BY p.item_id`).all();
  const old = visible();
  expect(old.map(row=>row.item_id)).toEqual([...items].sort());
  const contents = old.map(row=>readFileSync(resolve(root,row.path)));
  // Abort only the selected operation's final transaction. The externally
  // completed destination and the database survive; the temp trigger does not.
  f.db.exec("CREATE TEMP TABLE interrupted_run(id TEXT PRIMARY KEY)");
  f.db.run("INSERT INTO interrupted_run VALUES (?)",[run]);
  f.db.exec(`CREATE TEMP TRIGGER lose_completion BEFORE UPDATE OF status ON operations
    WHEN NEW.status='done' AND NEW.id IN (SELECT id FROM interrupted_run)
    BEGIN SELECT RAISE(ABORT,'Lost upgrade completion'); END`);
  const finish = ()=>until(f,services,()=>f.repo.getJobStatus(job)==="succeeded");
  await expect(finish()).rejects.toThrow("Lost upgrade completion");
  expect(sends).toEqual([nativeId]);
  await f.reopen();
  expect(f.repo.getJobExecution(job)!.run_id).toBe(run);
  expect(f.repo.operations.get(run)?.status).not.toBe("done");
  const pending = visible();
  expect(pending.map(row=>row.item_id)).toEqual([...items].sort());
  const prior = new Set(old.map(row=>row.version_id));
  const upgraded = pending.filter(row=>!prior.has(row.version_id));
  expect([0,items.length]).toContain(upgraded.length);
  for (const [i,row] of pending.entries()) {
    const expected = upgraded.length ? replacement[items.indexOf(row.item_id)]! : contents[i]!;
    expect(readFileSync(resolve(root,row.path)).equals(expected)).toBe(true);
  }
  await finish();
  await f.reopen();
  const after = visible();
  expect(after.map(row=>row.item_id)).toEqual([...items].sort());
  expect(new Set(after.map(row=>row.version_id)).size).toBe(1);
  expect(prior.has(after[0]!.version_id)).toBe(false);
  if (upgraded.length) expect(after).toEqual(upgraded);
  for (const row of after) expect(readFileSync(resolve(root,row.path)).equals(replacement[items.indexOf(row.item_id)]!)).toBe(true);
  expect(f.repo.operations.get(run)?.status).toBe("done");
  expect(sends).toEqual([nativeId]);
  expect(f.db.query("SELECT count(*) FROM lifecycle_versions").values()).toEqual([[prior.size+1]]);
  expect(f.db.query("SELECT version_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
},15000);

function multipartBook(f:Host) {
  const root = f.settings.libraryRoot = join(f.root,"books");
  f.repo.updateSettings(f.settings);
  const bookId = f.repo.catalog.createBook({title:"Piranesi",author:"Susanna Clarke",addedByUserId:f.user.id}).id;
  const contents:Record<string,Record<string,Buffer>> = {};
  const parts = ["first","last"].map(guid=>{
    const name = guid+".pdf";
    const bytes = Buffer.from("%PDF-1.4\n"+guid);
    const torrentBytes = bookTorrentMetainfo(name,bytes);
    const infoHash = infoHashFromTorrentBytes(torrentBytes);
    contents[infoHash] = {[name]:bytes};
    const source = {provider:"external",providerGuid:guid,url:"https://fixture.invalid/"+guid,infoHash};
    f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
    return {...source,guid,title:"Piranesi "+guid,mediaType:"ebook"};
  });
  const client = new FakeBookTorrentClient(root,{contents,completeAfterPolls:1});
  const {jobId} = queueBookSelection(f.repo,{bookId,parts,mediaType:"ebook"});
  return {jobId,services:{bookTorrentClient:client},items:["ebook:"+bookId],root,
    hashes:parts.map(p=>p.infoHash),bytes:parts.map(p=>Object.values(contents[p.infoHash]!)[0]!)};
}

async function multipartAlbum(f:Host) {
  const disc = albumClients(f.root);
  const names = ["part-1","part-2"];
  const family = disc.services.families[0]!;
  disc.services.discover = async ()=>names.map(offer);
  family.rank = ()=>[[0,1]];
  family.coverage = (_,files)=>{
    expect(files.map(file=>file.id).sort()).toEqual(names.map(name=>disc.disc(name).id).sort());
    return tracks.map((track,i)=>({itemId:track.id,fileIds:[disc.disc(names[i]!).id]}));
  };
  const services = {itemServices:disc.services};
  const {jobId} = await executeMethod(itemsRouter.routes.request,{...caller(f,f.user.id),...services},album);
  return {jobId:jobId!,services,items:tracks.map(track=>track.id),root:f.root,
    hashes:names.map(name=>offer(name).transfer.nativeId),bytes:names.map(name=>Buffer.alloc(4096,name))};
}

for (const family of ["book","synthetic album"]) test(family+": reconcile the second part and wait for the first before publishing",async()=>{
  await using f = await fixture();
  const {services,jobId,hashes,items,root,bytes} = family==="book" ? multipartBook(f) : await multipartAlbum(f);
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
  client.inspect = async (ref,files)=>progress(await inspect(ref,files));
  const groupClient = (services as Ports).itemServices?.client;
  if (groupClient?.inspectGroup) {
    const batch = groupClient.inspectGroup.bind(groupClient);
    groupClient.inspectGroup = async refs=>(await batch(refs)).map(row=>row && progress(row));
  }
  const reservations = ()=>hashes.map(infoHash=>f.repo.registrations.state({clientId:client.id,infoHash}).users.length);
  await expect(until(f,services,()=>false)).rejects.toThrow("Lost second part");
  expect(sends).toEqual(hashes);
  expect(reservations()).toEqual([0,1]);
  const run = f.repo.getJobExecution(jobId)!.run_id;
  await f.reopen();
  expect(reservations()).toEqual([0,1]);
  await until(f,services,()=>secondReady && f.repo.operations.get(run)?.status==="waiting");
  expect(reservations()).toEqual([0,0]);
  expect(active(f)).toEqual([]);
  if (family==="book") {
    expect(f.repo.assets.findAssetByProducer(jobId,0)).toBeNull();
    expect(f.repo.assets.findAssetByProducer(jobId,1)).not.toBeNull();
    expect(f.repo.assets.editions(Number(items[0]!.split(":")[1])).ebook).toBeFalsy();
  } else expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toEqual([]);
  await f.reopen();
  holdFirst = false;
  await until(f,services,()=>f.repo.getJobStatus(jobId)==="succeeded");
  await f.reopen();
  expect(f.repo.getJobExecution(jobId)!.run_id).toBe(run);
  expect(sends).toEqual(hashes);
  expect(active(f)).toEqual([...items].sort());
  expect(f.db.query("SELECT count(DISTINCT version_id) FROM lifecycle_publications WHERE status='active'").values()).toEqual([[1]]);
  expect(f.db.query(`SELECT c.owner_job_id,p.position,p.writer_job_id FROM lifecycle_choices c
    JOIN lifecycle_choice_parts p ON p.choice_id=c.id WHERE c.version_id IN
    (SELECT version_id FROM lifecycle_publications WHERE status='active') ORDER BY p.position`).values())
    .toEqual(hashes.map((_,i)=>[jobId,i,jobId]));
  const origins = f.db.query<{item_id:string;native_id:string;path:string},[]>(`SELECT s.item_id,t.native_id,f.path
    FROM lifecycle_file_sources s JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
    JOIN lifecycle_files f ON f.id=s.file_id JOIN lifecycle_transfers t ON t.id=o.transfer_id
    JOIN lifecycle_publications p ON p.item_id=s.item_id AND p.version_id=s.version_id AND p.status='active'
    ORDER BY o.part`).all();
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
  const visible = async ()=> (await executeMethod(routes.myRequest,caller(f,f.user.id),{requestId})).request;
  expect(await visible()).toMatchObject({requestedEpisodes:2,availableEpisodes:1});
  expect(f.repo.tv.missingEpisodes(requestId).map(ep=>ep.key)).toEqual([keys[1]!]);
  const retained = f.db.query("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'").values();
  const second = tv.addRelease("second",[keys[1]!]);
  queueTvSeasons(f.repo,requestId);
  await until(f,services,()=>active(f).length===2);
  expect(f.repo.tv.activeEpisodes(targetId)).toHaveLength(2);
  expect(await visible()).toMatchObject({requestedEpisodes:2,availableEpisodes:2});
  expect(f.db.query("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'").values()).toContainEqual(retained[0]!);
  expect(sent).toEqual([first.infoHash!,second.infoHash!]);
});

test("synthetic album"+partial,async()=>{
  await using f = await fixture();
  const disc = albumClients(f.root);
  const services = {itemServices:disc.services};
  disc.state.missingEncore = true;
  const {jobId} = await executeMethod(itemsRouter.routes.request,{...caller(f,f.user.id),...services},album);
  await expect(until(f,services,()=>false)).rejects.toThrow("Publication not verified");
  await f.reopen();
  expect(active(f)).toEqual([]);
  const submitted = [...disc.published.keys()];
  expect(submitted).toHaveLength(1);
  for (const item of itemIds) expect(owners(f,item)).toEqual([f.user.id]);
  disc.state.missingEncore = false;
  await until(f,services,()=>f.repo.getJobStatus(jobId!)==="succeeded");
  expect(active(f)).toEqual(itemIds);
  expect([...disc.published.keys()]).toEqual(submitted);
  expect(disc.registrations).toEqual(["original"]);
});

test("book"+partial,async()=>{
  await using f = await fixture();
  using book = books(f);
  const {bookId,services} = book;
  const jobs = admitBookFormats(f.repo,bookId,["ebook","audio"]).jobIds;
  expect(new Set(jobs).size).toBe(2);
  await until(f,services,()=>!!f.repo.assets.editions(bookId).ebook);
  await f.reopen();
  const original = f.repo.assets.editions(bookId).ebook!.manifestation.id;
  const empty = startMockTorznab({results:[],torrents:{}});
  try {
    f.settings.torznab = [{name:"empty",baseUrl:empty.baseUrl,apiKey:"fixture"}];
    f.repo.updateSettings(f.settings);
    const provider = model([{primaryQuery:"Piranesi audio",alternateQuery:null}]).provider;
    await until(f,{...services,modelProvider:provider},()=>empty.searches.length>0);
    await f.reopen();
    expect(active(f)).toEqual(["ebook:"+bookId]);
    expect(owners(f,"audio:"+bookId)).toEqual([f.user.id]);
    expect(f.repo.assets.editions(bookId).ebook!.manifestation.id).toBe(original);
    expect(f.db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[book.hash]]);
  } finally { empty.stop(); }
});

async function acquiredDisc(f:Host) {
  const disc = albumClients(f.root);
  const services = {itemServices:disc.services,retentionAdapters:f.adapters};
  const request = await executeMethod(itemsRouter.routes.request,{...caller(f,f.user.id),...services},album);
  await until(f,services,()=>f.repo.getJobStatus(request.jobId!)==="succeeded");
  const canonical = disc.disc("original").path;
  const {nativeId,clientId} = offer("original").transfer;
  const ref = {nativeId,clientId};
  const [member] = await disc.services.client.files(ref);
  const seed = member!.path;
  const bytes = readFileSync(canonical);
  expect(bytes).toEqual(Buffer.alloc(4096,"original"));
  expect(active(f)).toEqual(itemIds);
  expect(disc.published.size).toBe(1);
  const version = [...disc.published.keys()][0]!;
  for (const id of itemIds) {
    expect(owners(f,id)).toEqual([f.user.id]);
    const track = disc.published.get(version)!.find(row=>row.itemId===id)!;
    expect(track.files).toHaveLength(1);
    expect(readFileSync(track.files[0]!.path)).toEqual(bytes);
    f.repo.itemJobs.store.accessed(id,version);
    expect(f.repo.itemJobs.store.usage(id,version).days).toBe(1);
  }
  expect(lstatSync(seed).isSymbolicLink()).toBe(true);
  expect(statSync(seed).ino).toBe(statSync(canonical).ino);

  // A daemon view pointing back at the object is not an independent seed.
  const now = Date.now()+91*86400000;
  f.adapters.now = ()=>now;
  const protectedJob = f.repo.createJob({type:"retention_cleanup",maxAttempts:1});
  await until(f,services,()=>f.repo.getJobStatus(protectedJob.id)==="succeeded");
  expect(f.db.query("SELECT id FROM lifecycle_evictions").values()).toEqual([]);
  expect(active(f)).toEqual(itemIds);
  expect(readFileSync(seed)).toEqual(bytes);
  expect(disc.published.size).toBe(1);

  // Model a client retaining an independent copy at its original location.
  // Never write through the symlink or grant permission in the database.
  copyFileSync(canonical,seed+".independent");
  renameSync(seed+".independent",seed);
  expect(lstatSync(seed).isFile()).toBe(true);
  expect(statSync(seed).ino).not.toBe(statSync(canonical).ino);
  expect(readFileSync(seed)).toEqual(bytes);
  expect(await disc.services.client.inspect(ref)).toMatchObject({ref,complete:true});
  disc.observations.length = 0;
  disc.rpc.reads.length = 0;
  return {disc,canonical,seed,ref,version};
}

// Start from owned holdings, not an artificial removal plan. The real collector
// must audit the disk and any external seed before it can reserve the files.
for (const family of families) test(family+": reconcile interrupted disk cleanup without losing demand or seed bytes",async()=>{
  await using f = await fixture();
  await using tv = family==="TV pack" ? await wholeSeason({},f) : undefined;
  if (tv) tv.adapters.observeDisk = f.adapters.observeDisk;
  const book = family==="book" ? await addEdition(f) : undefined;
  const movie = family==="movie" ? await f.add(42) : undefined;
  const acquired = family==="synthetic album" ? await acquiredDisc(f) : undefined;
  const files = tv?.files ?? (movie ? [movie] : acquired ? [acquired] : [{canonical:book!.file,seed:null}]);
  const seeds = files.flatMap(file=>file.seed ? [{path:file.seed,bytes:readFileSync(file.seed)}] : []);
  const claims = ()=>f.db.query("SELECT id,user_id,item_id FROM lifecycle_demands WHERE withdrawn_at IS NULL ORDER BY id,item_id").values();
  const before = claims();
  expect(before.length).toBeGreaterThan(0);
  const journal = ()=>f.db.query<{id:string;result_json:string|null},[]>("SELECT id,result_json FROM lifecycle_evictions").all();
  const services = {retentionAdapters:f.adapters,tvRetentionAdapters:tv?.adapters,itemServices:acquired?.disc.services};
  const job = f.repo.createJob({type:"retention_cleanup",maxAttempts:1});
  const interrupted = (step:string)=>{ if (step==="file-unlinked") throw Error("Interrupted cleanup"); };
  f.adapters.afterCheckpoint = interrupted;
  if (tv) tv.adapters.afterCheckpoint = interrupted;
  await expect(until(f,services,()=>f.repo.getJobStatus(job.id)==="succeeded")).rejects.toThrow("Interrupted cleanup");
  const intent = journal();
  expect(intent).toEqual([{id:expect.any(String),result_json:null}]);
  expect((await Promise.all(files.map(file=>Bun.file(file.canonical).exists()))).includes(false)).toBe(true);
  delete f.adapters.afterCheckpoint;
  if (tv) delete tv.adapters.afterCheckpoint;
  await f.reopen();
  expect(journal()).toEqual(intent);
  f.repo.retryJob(job.id);
  await until(f,services,()=>f.repo.getJobStatus(job.id)==="succeeded");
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
    const {disc,ref,version} = acquired;
    expect(disc.observations.includes("original") || disc.rpc.reads.includes(ref.nativeId)).toBe(true);
    for (const id of itemIds) expect(f.repo.itemJobs.store.usage(id,version).days).toBe(1);
    expect(disc.published.size).toBe(0);
    expect(disc.registrations).toEqual(["original"]);
    expect(disc.removals).toEqual([]);
    expect(disc.rpc.sends).toEqual([]);
    expect(await disc.services.client.inspect(ref)).toMatchObject({ref,complete:true});
    expect(f.db.query("SELECT client_id,native_id FROM lifecycle_transfers").values()).toEqual([[ref.clientId,ref.nativeId]]);
  } else if (family!=="book") {
    expect(seeds).toHaveLength(files.length);
    expect(new Set(tv?.rpcCalls ?? f.rpcCalls)).toEqual(new Set(["torrent-get"]));
  }
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
},15000);
