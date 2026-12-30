import { registerVideo, movieVersionFor } from "../fixtures/video-state";
import { readdir } from "node:fs/promises";
import { join } from "node:path";
import { videoClock } from "../fixtures/video-providers";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import { forCrossSeedOffer, forMovieAdmission } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { defaultSettings } from "@podible/application/settings";
import { searchInventory } from "../../src/media/indexer-discovery";
import { runSearchBatch } from "../../src/library/service";
import { providers } from "../../src/worker/lifecycle/providers";
import { libraryFormats } from "@podible/application/formats";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { queueMovieAcquisition } from "../../src/movies/service";
import { movieLibrary } from "../fixtures/movie-library";
import { fixtureMovie } from "../fixtures/movie-services";

test("One search combines eligible endpoints and separates outages from disabled and empty sources", async () => {
  const calls: string[] = [];
  const server = Bun.serve({
    hostname:"127.0.0.1", port:0,
    fetch(request) {
      const {pathname} = new URL(request.url);
      if (pathname.startsWith("/offline")) return new Response(null,{status:503});
      if (pathname.endsWith("/indexerstatus")) return Response.json([]);
      if (pathname.endsWith("/indexer")) return Response.json([1,2].map(id => ({
        id, enable:id === 1, supportsSearch:true, protocol:"torrent", name:"source-"+id,
        capabilities:{categories:[2000,5000,3030,7020].map(id => ({id}))},
      })));
      calls.push(pathname);
      if (pathname.startsWith("/bad")) return new Response(null,{status:503});
      const item = pathname.startsWith("/empty") ? "" :
        "<item><title>Example</title><guid>example</guid><link>https://example.invalid/file</link></item>";
      return new Response("<rss><channel>"+item+"</channel></rss>");
    },
  });
  try {
    const base = server.url.origin;
    const source = (name:string) => ({name,baseUrl:base+"/"+name});
    const prowlarr = {url:base,apiKey:"fixture"};
    const settings = defaultSettings({prowlarr,torznab:[source("1"),source("direct/api"),source("bad/api")]});
    for (const media of libraryFormats) {
      calls.length = 0;
      const batch = await searchInventory(settings,media,"Example "+media);
      expect(batch.results.map(result => result.provider).sort()).toEqual(["direct/api","source-1"]);
      expect(batch.failures.map(failure => failure.kind)).toEqual(["unavailable"]);
      expect(calls.filter(path => !path.startsWith("/bad")).sort()).toEqual(["/1/api","/direct/api"]);
    }
    const offline = defaultSettings({prowlarr:{...prowlarr,url:base+"/offline"},torznab:[source("direct/api")]});
    const book = await runSearchBatch(offline,{query:"Book",media:"audio"});
    expect(book.results).toHaveLength(1);
    expect(book.failures[0]?.kind).toBe("unavailable");
    offline.tv.managedRoot = process.cwd();
    const tv = await providers(offline,"tv").search("Show");
    expect(tv.offers).toHaveLength(1);
    expect(tv.deferred).toHaveLength(1);
    const disabled = await searchInventory(defaultSettings(),"movie","Disabled");
    expect(disabled.failures.map(f => [f.kind,f.retryAt])).toEqual([["configuration",null]]);
    const empty = await searchInventory(defaultSettings({torznab:[source("empty/api")]}),"movie","Empty");
    expect(empty.results).toEqual([]);
    expect(empty.failures).toEqual([]);
  } finally {
    server.stop(true);
  }
});

test("a second acquisition joining during the last stall check keeps the original transfer running", async () => {
  const s = await movieLibrary();
  try {
    using ports = s.providers();
    using clock = videoClock(s.db);
    const {fixture,repo} = s;
    const first = fixture.addOffer("stalled",1920,true);
    const acquisition = s.enqueue();
    const tick = operationDispatcher({...s.context,downloadNetworkAvailable:async()=>true});
    await tick();
    const original = fixture.downloads.get(first.infoHash!)!;
    fixture.addOffer("backup",1280);
    const client = fixture.services.client;
    const ref = {clientId:client.id,nativeId:first.infoHash!};
    const transfer = repo.movies.torrent(ref.clientId,ref.nativeId)!;
    const participants = () => s.db.query(
      "SELECT acquisition_id FROM lifecycle_acquisition_transfers WHERE transfer_id='torrent:' || ? || ':' || ?"
    ).all(ref.clientId,ref.nativeId);
    expect(participants()).toHaveLength(1);
    const inspect = client.inspect.bind(client);
    let joined = false;
    client.inspect = async current => {
      const seen = await inspect(current);
      if (!joined && fixture.stats.searches > 1 && current.nativeId === ref.nativeId) {
        const {targetId} = repo.movies.request(s.user.id,fixtureMovie,{
          ...policy,preferredCodecs: ["h264"],
        });
        const other = queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial").acquisition;
        registerVideo(repo.movies, other.id,ref,original.location,first.key);
        joined = true;
      }
      return seen;
    };
    original.polls += 600;
    clock.advance();
    await tick();
    expect(joined).toBe(true);
    expect(participants()).toHaveLength(2);
    expect(original.resumed).toBe(true);
    expect(fixture.stats).toMatchObject({quiesces:0,removals:0,rechecks:0});
  } finally { await s.close(); }
});

test("a local source withdrawn during destination verification cannot authorize another publication",async()=>{
  const s=await movieLibrary();
  try {
    using ports=s.providers();
    using clock=videoClock(s.db);
    const tick=operationDispatcher(s.context);
    s.fixture.addOffer("first",1280);
    s.enqueue();
    await tick();
    clock.advance();
    await tick();
    const first=s.repo.movies.target(s.request.targetId)?.active_version_id;
    expect(first).toBeGreaterThan(0);
    const links=async()=> (await readdir(join(s.root,"views/plex/movies"),{recursive:true,withFileTypes:true}))
      .filter(entry=>entry.isSymbolicLink()).map(entry=>entry.name);
    const before=await links();
    expect(before).toHaveLength(1);
    const second=s.repo.movies.request(s.user.id,fixtureMovie,{...policy,preferredCodecs:["h264"]});
    queueMovieAcquisition(forMovieAdmission(s.repo),second.targetId,"initial");
    const verify=s.fixture.services.library.verify;
    s.fixture.services.library.verify=async()=>{
      s.fixture.services.library.verify=verify;
      s.repo.movies.withdrawRequest(s.request.requestId);
      s.fixture.addOffer("replacement",1920);
      return true;
    };
    await tick();
    expect(s.repo.movies.target(second.targetId)?.active_version_id).toBeNull();
    expect(s.fixture.stats).toMatchObject({searches:2,snatches:2});
    expect(await links()).toEqual(before);
    expect(s.db.query("SELECT 1 FROM lifecycle_publication_intents WHERE scope=?").get("movie:"+second.targetId)).toBeNull();
    clock.advance();
    await operationDispatcher(s.context)();
    expect(s.repo.movies.target(second.targetId)?.active_version_id).toBeGreaterThan(first!);
    expect(s.fixture.stats).toMatchObject({searches:2,snatches:2});
  } finally {await s.close();}
});

test("local fulfillment skips search but an upgrade still downloads and reuses saved matches", async () => {
  const s = await movieLibrary();
  try {
    using ports = s.providers();
    using clock = videoClock(s.db);
    const {repo,fixture} = s, {stats,services} = fixture;
    const tick = operationDispatcher(s.context);
    fixture.addOffer("first",1280);
    const initial = s.enqueue();
    await tick();
    clock.advance();
    await tick();
    const version = movieVersionFor(repo.movies, initial.id);
    expect(version).toBeGreaterThan(0);
    const second = repo.movies.request(s.user.id, fixtureMovie, {
      ...policy, preferredCodecs: ["h264"],
    });
    expect(second.targetId).not.toBe(s.request.targetId);
    const local = queueMovieAcquisition(forMovieAdmission(repo), second.targetId, "initial").acquisition;
    await tick();
    expect(repo.operations.get("acquisition:movie:" + local.id)?.status).toBe("done");
    expect(repo.movies.target(second.targetId)?.active_version_id).toBe(version);
    expect(stats).toMatchObject({searches:1,snatches:1});
    const better = fixture.addOffer("better",1920);
    // A second tracker has the same payload under a different torrent name.
    // An alias for the winner's already registered info hash needs no work.
    const copy = {...fixture.addOffer("saved",1920,false,undefined,undefined,Buffer.from("synthetic movie bytes better")),
      provider:"Other",url:"https://other.invalid/copy"};
    const alias = {...better,key:"same",provider:"Alias",url:"https://alias.invalid/same"};
    expect(copy.infoHash).not.toBe(better.infoHash);
    const search = services.search;
    services.search = async (...args) => ({...await search(...args),offers:[better,copy,alias]});
    const upgrade = s.enqueue("upgrade");
    await tick();
    clock.advance();
    await tick();
    expect(repo.operations.get("acquisition:movie:" + upgrade.id)?.status).toBe("done");
    expect(repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(version!);
    expect(repo.movies.target(second.targetId)?.active_version_id).toBe(version);
    expect(stats).toMatchObject({searches:2,snatches:2});
    expect(repo.crossSeed.receipts()).toHaveLength(1);
    const [receipt] = repo.crossSeed.receipts();
    expect(receipt?.origin).toBe("acquisition-search");
    expect(crossSeedOffer(forCrossSeedOffer(repo),receipt!.command)).toMatchObject(copy);
    await tick();
    expect(repo.crossSeed.receipt(receipt!.command.operationId)?.outcome?.kind).toBe("skipped");
    expect(stats).toMatchObject({searches:2,snatches:2});
  } finally { await s.close(); }
});

test("a verified upgrade under another policy replaces the incumbent without another search or transfer",async()=>{
  const s=await movieLibrary();
  try {
    using ports=s.providers();
    using clock=videoClock(s.db);
    const tick=operationDispatcher(s.context);
    const {repo,fixture}=s;
    fixture.addOffer("first",1280);
    s.enqueue();
    await tick();
    clock.advance();
    await tick();
    const current=()=>repo.movies.target(s.request.targetId)?.active_version_id;
    const original=current();
    expect(original).toBeGreaterThan(0);
    fixture.addOffer("better",1920);
    const second=repo.movies.request(s.user.id,fixtureMovie,{
      ...policy,tiers:policy.tiers.filter(t=>t.resolution===1080),
    });
    queueMovieAcquisition(forMovieAdmission(repo),second.targetId,"initial");
    await tick();
    clock.advance();
    await tick();
    const better=repo.movies.target(second.targetId)?.active_version_id;
    expect(better).toBeGreaterThan(original!);
    expect(current()).toBe(original);
    expect(fixture.stats).toMatchObject({searches:2,snatches:2});
    const upgrade=s.enqueue("upgrade");
    await tick();
    expect(current()).toBe(better);
    expect(repo.operations.get("acquisition:movie:"+upgrade.id)?.status).toBe("done");
    expect(fixture.stats).toMatchObject({searches:2,snatches:2});
  } finally {await s.close();}
});
