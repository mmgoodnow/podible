import { forBookAdmission, forQueueBookSelection } from "../fixtures/inputs";
import { rpcContext, rpcToken, type RpcOptions } from "../fixtures/rpc";
import { expect, test } from "bun:test";
import { join, resolve } from "node:path";
import { copyFileSync, lstatSync, readFileSync, renameSync, statSync } from "node:fs";
import { admitBookFormats } from "../../src/library/service";
import { moviesRouter, movieRequestsRouter } from "../../src/rpc/movies-router";
import { tvRouter } from "../../src/rpc/tv-router";
import { itemsRouter } from "../../src/rpc/items-router";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { queueBookSelection } from "../../src/media/book-selection";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import type { DownloadLocation, TorrentSnapshot } from "../../src/media/torrent-client";
import type { WorkerHost } from "../fixtures/native-worker";
import { addEdition, fixture } from "../fixtures/pressure";
import { fixture as wholeSeason } from "../fixtures/whole-season";
import { bookProviders, bookTorrent } from "../fixtures/book-providers";
import { bookClient, journeyClient } from "../fixtures/journeys";
import { album, albumClients, itemIds, tracks, offer } from "../fixtures/album";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";
import { FakeBookTorrentClient, bookTorrentMetainfo } from "../mocks/book-torrent";
import { startMockTorznab } from "../mocks/torznab";
import { model } from "../fixtures/model";
import { dispatchUntil as until, prepareUpgrade, type Family } from "./upgrade";

type Host = Awaited<ReturnType<typeof fixture>>;
type Ports = Partial<WorkerHost>;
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

function books(f:Host) {
  const root = f.settings.libraryRoot = join(f.root,"books");
  const name = "Piranesi.pdf", bytes = Buffer.from("%PDF-1.4\nPiranesi");
  const torrent = bookTorrentMetainfo(name,bytes);
  const hash = infoHashFromTorrentBytes(torrent);
  const indexer = startMockTorznab({results:[{title:"Piranesi Susanna Clarke English PDF",torrentId:"pdf",size:bytes.length,infoHash:hash}],torrents:{pdf:torrent}});
  f.settings.torznab = [{name:"fixture",baseUrl:indexer.baseUrl,apiKey:"fixture"}];
  f.settings.agents.apiKey = "fixture";
  f.repo.settings.updateSettings(f.settings);
  const bookId = f.repo.catalog.createBook({title:"Piranesi",author:"Susanna Clarke",addedByUserId:f.user.id}).id;
  const client = new FakeBookTorrentClient(root,{contents:{[hash]:{[name]:bytes}},completeAfterPolls:1});
  const provider = model([{primaryQuery:"Piranesi Susanna Clarke",alternateQuery:null},
    {selections:[{parts:[0]}],confidence:1,reason:"English PDF"},
    {selectedIndices:[0],confidence:1,reason:"One PDF"}]).provider;
  return {bookId,hash,bytes,services:{bookTorrentClient:client,modelProvider:provider},[Symbol.dispose]:indexer.stop};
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
      const disc = albumClients(f.root);
      const services = {itemServices:disc.services};
      const request = (id:number)=>caller(f, id, services).execute(itemsRouter.routes.request, album);
      const first = await request(user);
      return {acquisitionId:first.acquisitionId,services,items:itemIds,[Symbol.dispose]:noop,
        join:request,withdraw:()=>caller(f, user, services).execute(itemsRouter.routes.withdraw, {requestId:first.requestId})};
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
  const {job,services,items,nativeId,root,replacement} = await prepareUpgrade(f,family,false);
  const client = journeyClient(services);
  const add = client.ensureAdded.bind(client);
  const sends:string[] = [];
  client.ensureAdded = async input=>{
    const ref = await add(input);
    sends.push(ref.nativeId);
    return ref;
  };
  const run = f.repo.jobs.getJobExecution(job)!.run_id;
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
  const finish = ()=>until(f,services,()=>f.repo.jobs.getJobStatus(job)==="succeeded");
  await expect(finish()).rejects.toThrow("Lost upgrade completion");
  expect(sends).toEqual([nativeId]);
  await f.reopen();
  expect(f.repo.jobs.getJobExecution(job)!.run_id).toBe(run);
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
  f.repo.settings.updateSettings(f.settings);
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
  const {acquisitionId} = queueBookSelection(forQueueBookSelection(f.repo),{bookId,parts,mediaType:"ebook"});
  return {acquisitionId,services:{bookTorrentClient:client},items:["ebook:"+bookId],root,
    hashes:parts.map(p=>p.infoHash),bytes:parts.map(p=>Object.values(contents[p.infoHash]!)[0]!)};
}

async function multipartAlbum(f:Host) {
  const disc = albumClients(f.root);
  const names = ["part-1","part-2"];
  disc.services.discover = async ()=>[...names].reverse().map(offer);
  disc.probes.inventory = files=>{
    expect(files.map(file=>file.id).sort()).toEqual(names.map(name=>disc.disc(name).id).sort());
  };
  const services = {itemServices:disc.services};
  const {acquisitionId} = await caller(f, f.user.id, services).execute(itemsRouter.routes.request, album);
  return {acquisitionId:acquisitionId!,services,items:tracks.map(track=>track.id),root:f.root,
    hashes:names.map(name=>offer(name).transfer.nativeId),bytes:names.map(name=>Buffer.alloc(4096,name))};
}

for (const family of ["book","synthetic album"]) test(family+": reconcile the second part and wait for the first before publishing",async()=>{
  await using f = await fixture();
  const {services,acquisitionId,hashes,items,root,bytes} = family==="book" ? multipartBook(f) : await multipartAlbum(f);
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
  const run = "acquisition:"+acquisitionId;
  await f.reopen();
  expect(reservations()).toEqual([0,1]);
  await until(f,services,()=>secondReady && f.repo.operations.get(run)?.status==="waiting");
  expect(reservations()).toEqual([0,0]);
  expect(active(f)).toEqual([]);
  if (family==="book") {
    const inspected = f.db.query(`SELECT DISTINCT t.native_id FROM lifecycle_engine_events e,
      json_each(e.decision,'$.changes') c JOIN lifecycle_transfers t ON t.id=c.value->>'$.inspection.transfer'
      WHERE e.acquisition_id=? AND c.value->>'$.kind'='record-inspection'`).values(acquisitionId);
    expect(inspected).toEqual([[hashes[1]]]);
    expect(f.repo.assets.editions(Number(items[0]!.split(":")[1])).ebook).toBeFalsy();
  } else expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toEqual([]);
  await f.reopen();
  holdFirst = false;
  await until(f,services,()=>f.repo.operations.get(run)?.status==="done");
  await f.reopen();
  expect(f.repo.operations.get(run)?.input_json).toBe(JSON.stringify({acquisitionId}));
  expect(sends).toEqual(hashes);
  expect(active(f)).toEqual([...items].sort());
  expect(f.db.query("SELECT count(DISTINCT version_id) FROM lifecycle_publications WHERE status='active'").values()).toEqual([[1]]);
  expect(f.db.query(`SELECT c.owner_acquisition_id,p.position,p.writer_acquisition_id FROM lifecycle_choices c
    JOIN lifecycle_choice_parts p ON p.choice_id=c.id WHERE c.version_id IN
    (SELECT version_id FROM lifecycle_publications WHERE status='active') ORDER BY p.position`).values())
    .toEqual(hashes.map((_,i)=>[acquisitionId,i,acquisitionId]));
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
  const disc = albumClients(f.root);
  const services = {itemServices:disc.services};
  disc.state.missingEncore = true;
  const {acquisitionId} = await caller(f, f.user.id, services).execute(itemsRouter.routes.request, album);
  await expect(until(f,services,()=>false)).rejects.toThrow("Publication not verified");
  await f.reopen();
  expect(active(f)).toEqual([]);
  const submitted = [...disc.published.keys()];
  expect(submitted).toHaveLength(1);
  for (const item of itemIds) expect(owners(f,item)).toEqual([f.user.id]);
  disc.state.missingEncore = false;
  await until(f,services,()=>f.repo.operations.get("acquisition:"+acquisitionId)?.status==="done");
  expect(active(f)).toEqual(itemIds);
  expect([...disc.published.keys()]).toEqual(submitted);
  expect(disc.registrations).toEqual(["original"]);
});

test("book"+partial,async()=>{
  await using f = await fixture();
  using book = books(f);
  const {bookId,services} = book;
  const acquisitions = admitBookFormats(forBookAdmission(f.repo),bookId,["ebook","audio"]).acquisitionIds;
  expect(new Set(acquisitions).size).toBe(2);
  await until(f,services,()=>!!f.repo.assets.editions(bookId).ebook);
  await f.reopen();
  const original = f.repo.assets.editions(bookId).ebook!.manifestation.id;
  const empty = startMockTorznab({results:[],torrents:{}});
  try {
    f.settings.torznab = [{name:"empty",baseUrl:empty.baseUrl,apiKey:"fixture"}];
    f.repo.settings.updateSettings(f.settings);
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
  const request = await caller(f, f.user.id, services).execute(itemsRouter.routes.request, album);
  await until(f,services,()=>f.repo.operations.get("acquisition:"+request.acquisitionId)?.status==="done");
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
  const protectedJob = f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
  await until(f,services,()=>f.repo.jobs.getJobStatus(protectedJob.id)==="succeeded");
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
