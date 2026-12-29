import { ReleaseInboxRepo } from "../../src/media/release-inbox";
import { expect, spyOn, test } from "bun:test";
import { indexerFailure } from "@podible/application/providers";
import { rememberSelectedCopies } from "../../src/media/selected-copies";
import { readFile, stat, unlink, writeFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";
import { calls, external, feedSource, presentFeed, release, sourceRow, type Offering } from "../architecture/lifecycle-client";
import { worker } from "../architecture/lifecycle-probes";
import * as offers from "../../src/media/offers";
import { videoClock } from "../fixtures/video-providers";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { indexerGateway } from "../../src/media/indexer-gateway";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { queueMovieAcquisition } from "../../src/movies/service";
import { forMovieAdmission, forRememberSelectedCopies } from "../fixtures/inputs";

const title = "A Fixture Film 2024 1080p WEB";
const movie: Offering = { media:"movie", title, path:title+".mkv", file:"video.mkv" };
const lower: Offering = { media:"movie", title:"A Fixture Film 2024 720p WEB", path:"A Fixture Film 2024 720p WEB.mkv", file:"small.mkv" };
const request = (app: Awaited<ReturnType<typeof scenario>>) => app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});

test("a capacity rejection before restart leaves the movie blocked, not waiting for a new release", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-space");
  f.settings.retention.minimumFreeBytes = Number.MAX_SAFE_INTEGER;
  f.repo.settings.updateSettings(f.settings);
  await app.present([movie]);
  await request(app);
  await app.run();
  await app.run();
  expect(app.count("search")).toBe(1);
  expect(app.count("add-request")).toBe(0);
  expect(app.sql("SELECT status FROM operations WHERE kind='acquisition'")).toEqual([["waiting"]]);
  expect(app.sql("SELECT count(*) FROM lifecycle_engine_events WHERE decision LIKE '%\"capacity\"%'")).toEqual([[1]]);
},20_000);

test("Plex infrastructure failure retains the current version and does not reacquire unrelated releases", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-plex");
  await app.present([lower]);
  await request(app);
  await app.run("baseline");
  const before = app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
  expect(before).toHaveLength(1);
  const { managedRoot, plexViewPath } = f.settings.movies;
  const plexFile = calls(f.root).find(c=>c.kind==="plex")!.subject;
  const view = join(managedRoot,"views/plex/movies",relative(plexViewPath,plexFile));
  const bytes = await readFile(view);
  const inode = (await stat(view)).ino;
  await app.present([movie, lower]);
  await presentFeed(f.root,"movie",[movie]);
  await app.rpc("indexerFeeds.sync",{});
  await app.run("hold");
  await app.run("hold");
  expect(app.count("accepted")).toBe(2);
  expect(app.count("search")).toBe(1);
  expect(app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'")).toEqual(before);
  expect((await stat(view)).ino).toBe(inode);
  expect(await readFile(view)).toEqual(bytes);
},20_000);

test("partial provider deferrals survive replay and do not consume acquisition attempts or become no-results", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-deferred");
  f.settings.torznab.push({name:"Empty",baseUrl:"https://empty.invalid/api"});
  await request(app);
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network request"));
  using search = spyOn(indexerGateway,"search").mockResolvedValue({results:[],failures:[
    indexerFailure("Fixture",429,Date.now()+60_000),
  ]});
  const tick = () => operationDispatcher({db:f.db,getSettings:()=>f.settings})();
  expect(await tick()).toBe(true);
  expect(await tick()).toBe(false);
  expect(search).toHaveBeenCalledTimes(1);
  expect(search.mock.calls[0]![0].map(source=>source.name)).toEqual(["Fixture","Empty"]);
  expect(offline).not.toHaveBeenCalled();
  expect(app.sql("SELECT status,failures FROM operations WHERE kind='acquisition'")).toEqual([["waiting",0]]);
  expect(app.sql("SELECT status FROM lifecycle_acquisitions")).toEqual([["open"]]);

  // An early wake survives restart but cannot contact a cooling indexer.
  // A matching RSS delivery can still finish the pending search immediately.
  const [id] = app.sql("SELECT id FROM operations WHERE kind='acquisition'").flat();
  expect(f.repo.operations.wake(String(id))).toBe(true);
  await app.present([movie]);
  await app.run();
  expect(app.count("search")).toBe(0);
  expect(app.count("accepted")).toBe(0);
  await presentFeed(f.root,"movie",[movie]);
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  expect(app.count("search")).toBe(0);
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toHaveLength(1);
  expect(app.sql("SELECT status,failures FROM operations WHERE kind='acquisition'")).toEqual([["done",0]]);
},20_000);

test("a replayed metadata read refreshes only the original provider after expiry", async () => {
  await using f = await fixture();
  const app = await scenario(f,"metadata-replay");
  f.settings.torznab.push({name:"Other",baseUrl:"https://other.invalid/api"});
  await app.present([{...movie,incomplete:true}]);
  await request(app);
  using ports = external(f.root,"finish");
  using clock = videoClock(f.db);
  const original = sourceRow(f.root,movie);
  const rotated = original.url + "?fresh";
  const queries: string[] = [];
  const sources: string[][] = [];
  using search = spyOn(indexerGateway,"search").mockImplementation(async (providers,query,media) => {
    queries.push(query);
    sources.push(providers.map(p=>p.name));
    return {results:[{...original,mediaType:media,url:queries.length===1 ? original.url : rotated}],failures:[]};
  });
  const urls: string[] = [];
  const failures = [429,401,403,410];
  using metadata = spyOn(offers,"fetchReleaseMetainfo").mockImplementation(async offer=>{
    urls.push(offer.url);
    const status = failures.shift();
    if (status) throw new offers.MetainfoHttpError(status,60_000);
    return release(f.root,movie).meta;
  });
  const tick = () => operationDispatcher({db:f.db,getSettings:()=>f.settings})();
  expect(await tick()).toBe(true);
  expect(await tick()).toBe(false);
  for (const status of [401,403]) {
    clock.advance();
    await expect(tick()).rejects.toThrow("HTTP "+status);
    expect(queries).toHaveLength(1);
    expect(app.count("accepted")).toBe(0);
  }
  expect(app.sql("SELECT failures FROM operations WHERE kind='acquisition'")).toEqual([[2]]);
  clock.advance();
  expect(await tick()).toBe(true);
  expect(queries).toEqual([queries[0]!,queries[0]!]);
  expect(sources).toEqual([["Fixture","Other"],["Fixture"]]);
  expect(urls).toEqual([original.url,original.url,original.url,original.url,rotated]);
  expect(app.count("accepted")).toBe(1);
},20_000);

async function retryFeed(change?: "missing"|"moved"|"media"|"title"|"id") {
  await using f = await fixture();
  const app = await scenario(f,"feed-replay");
  await app.present([{...movie,incomplete:true,visible:false}]);
  await request(app);
  await presentFeed(f.root,"movie",[movie]);
  await app.rpc("indexerFeeds.sync",{});
  using ports = external(f.root,"finish");
  using clock = videoClock(f.db);
  const urls: string[] = [];
  using metadata = spyOn(offers,"fetchReleaseMetainfo").mockImplementation(async offer=>{
    urls.push(offer.url);
    if (urls.length===1) throw new offers.MetainfoHttpError(429,60_000);
    return release(f.root,movie).meta;
  });
  const tick = () => operationDispatcher({...f.context,...feedSource(f.root)})();
  for (let i=0;i<8 && !urls.length;i++) expect(await tick()).toBe(true);
  const [entry] = app.sql("SELECT id FROM release_inbox").flat();
  const saved = f.repo.releaseInbox.entries([Number(entry)])[0]!;
  expect(urls).toEqual([saved.result.url]);
  const rotated = saved.result.url+"?fresh";
  expect(f.repo.releaseInbox.ingest(saved.feed_id,[{...saved.result,url:rotated,seeders:100}],new Date().toISOString())).toEqual([]);
  clock.advance();
  if (change) {
    const original = ReleaseInboxRepo.prototype.entries;
    using changed = spyOn(ReleaseInboxRepo.prototype, "entries").mockImplementation(function(this:ReleaseInboxRepo,ids){
      return original.call(this,ids).flatMap(row => {
        if (row.id!==saved.id) return [row];
        if (change==="missing") return [];
        if (change==="moved") return [{...row,feed_id:"different-feed"}];
        if (change==="id") return [{...row,id:row.id+1}];
        return [{...row,result:{...row.result,...(change==="media" ? {mediaType:"tv" as const} : {title:"another release"})}}];
      });
    });
    await expect(tick()).rejects.toThrow(change==="missing" ? "Missing feed entries" : "identity");
    expect(urls).toEqual([saved.result.url]);
    expect(app.count("accepted")).toBe(0);
    expect(app.count("search")).toBe(0);
    return;
  }
  expect(await tick()).toBe(true);
  expect(urls).toEqual([saved.result.url,rotated]);
  expect(app.count("search")).toBe(0);
  expect(app.count("accepted")).toBe(1);
}

test("a held RSS download reads the renewed inbox URL without searching again", () => retryFeed(),20_000);
test("a held RSS download refuses a missing, moved or changed inbox entry before retry",async()=>{
  for (const change of ["missing","moved","media","title","id"] as const) await retryFeed(change);
},30_000);

test("a stalled manual movie selection never authorizes an automatic replacement", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-stall");
  const manual = {...lower, incomplete:true};
  const target = f.repo.movies.request(f.user.id,fixtureMovie,f.settings.movies.qualityPolicy);
  const selected = releaseOfferFromResult(sourceRow(f.root,manual));
  queueMovieAcquisition(forMovieAdmission(f.repo),target.targetId,"initial",selected);
  await app.present([movie,manual]);
  await app.run();
  await presentFeed(f.root,"movie",[movie]);
  await app.rpc("indexerFeeds.sync",{});
  await worker(f.root,"finish",Date.now()+86_400_000);
  expect(app.count("search")).toBe(0);
  expect(calls(f.root).filter(c=>c.kind==="accepted").map(c=>c.subject)).toEqual([selected.infoHash!]);
  expect(app.active()).toEqual([]);
},20_000);

test("a movie cannot select a changed torrent under an existing cross-seed source key", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-source-key");
  const {request:owner} = await request(app);
  const selected = releaseOfferFromResult(sourceRow(f.root,movie));
  const scope = {media:"movie" as const,targetId:owner.targetId};
  const save = (infoHash:string) => rememberSelectedCopies(forRememberSelectedCopies(f.repo),
    scope,owner.acquisition.id,{...selected,infoHash});
  expect(save(selected.infoHash!).selected.key).toBe(selected.key);
  expect(()=>save("a".repeat(40))).toThrow("Selection identity changed");
  expect(save(selected.infoHash!).selected.infoHash).toBe(selected.infoHash);
  expect(app.count("add-request")).toBe(0);
},20_000);

test("an interrupted movie publication restores a missing view without another Plex call", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-repair");
  await app.present([movie]);
  await request(app);
  await app.run("crash-before-activation");
  const {managedRoot,plexViewPath} = f.settings.movies;
  const observed = calls(f.root).find(c=>c.kind==="plex")!.subject;
  const link = join(managedRoot,"views/plex/movies",relative(plexViewPath,observed));
  const inode = (await stat(link)).ino;
  await unlink(link);
  // Kill a second process after the reducer authorizes a repair. The next
  // worker must settle that exact grant before activating the movie.
  await app.run("crash-shared-repair");
  expect(app.active()).toEqual([]);
  expect(app.count("stopped-effect")).toBe(1);
  await app.run();
  await app.run();
  expect((await stat(link)).ino).toBe(inode);
  expect(app.sql("SELECT count(*) FROM lifecycle_engine_events WHERE event->>'$.receipt.result.kind'='view-repaired'")).toEqual([[1]]);
  expect(app.count("accepted")).toBe(1);
  expect(app.count("plex")).toBe(1);
  expect(app.active()).toHaveLength(1);
},20_000);

test("a conflicting file at an interrupted publication path is preserved and blocks activation", async () => {
  await using f=await fixture();
  const app=await scenario(f,"movie-repair-conflict");
  await app.present([movie]);
  await request(app);
  await app.run("crash-before-activation");
  const {managedRoot,plexViewPath}=f.settings.movies;
  const seen=calls(f.root).find(c=>c.kind==="plex")!.subject;
  const link=join(managedRoot,"views/plex/movies",relative(plexViewPath,seen));
  await unlink(link);
  await writeFile(link,"unmanaged",{flag:"wx"});
  await expect(worker(f.root,"finish")).rejects.toThrow("Cannot restore verified publication");
  expect(await readFile(link,"utf8")).toBe("unmanaged");
  expect(app.active()).toEqual([]);
  expect(app.count("accepted")).toBe(1);
  expect(app.count("plex")).toBe(1);
  expect(app.sql("SELECT 1 FROM lifecycle_engine_events WHERE decision->>'$.effects[0].action.kind'='repair-view'")).toEqual([]);
},20_000);

test("a new automatic search excludes prior movie transfers even under another listing", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-alias");
  await app.present([movie]);
  const {request:owner} = await request(app);
  await app.run();
  const hash = sourceRow(f.root,movie).infoHash!;
  const [record] = app.sql("SELECT registration_id FROM lifecycle_transfers WHERE registration_id IS NOT NULL");
  expect(record).toBeDefined();
  f.repo.releaseHealth.recordConfirmedNuke({
    reportId:crypto.randomUUID(), sourceTorrentId:Number(record![0]), reason:"Damaged movie",
  },f.user.id);
  const alternate = {...movie,path:title+" Replacement.mkv"};
  await app.present([{...movie,provider:"Alias"},alternate]);
  queueMovieAcquisition(forMovieAdmission(f.repo),owner.targetId,"recovery");
  await app.run("baseline");
  expect(app.count("search")).toBe(2);
  expect(calls(f.root).filter(c=>c.kind==="add-request").map(c=>c.subject)).toEqual([
    hash,sourceRow(f.root,alternate).infoHash!,
  ]);
},20_000);

test("only the configured Plex section wakes a waiting movie verification", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-plex-wake");
  f.settings.movies.plexSectionId = "7";
  f.repo.settings.updateSettings(f.settings);
  await app.present([movie]);
  await request(app);
  await app.run("hold");
  expect(app.count("plex")).toBeGreaterThan(0);
  expect(app.active()).toEqual([]);
  expect(f.repo.operations.signalPublications("plex:9")).toBe(0);
  expect(f.repo.operations.signalPublications("plex:7")).toBe(1);
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toHaveLength(1);
},20_000);

test("two requested movie policies share compatible bytes and keep independent publications", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-reuse");
  await app.present([movie]);
  const {request:first} = await request(app);
  await app.run();
  const [original] = app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
  expect(original).toBeDefined();
  const second = f.repo.movies.request(f.user.id,fixtureMovie,{
    ...f.settings.movies.qualityPolicy, preferredCodecs:["h264"],
  });
  expect(second.targetId).not.toBe(first.targetId);
  queueMovieAcquisition(forMovieAdmission(f.repo),second.targetId,"initial");
  await app.run();
  const current = app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
  expect(current).toContainEqual(original!);
  expect(current).toHaveLength(2);
  expect(app.count("accepted")).toBe(1);
},20_000);
