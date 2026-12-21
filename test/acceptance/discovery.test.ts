import { forCrossSeedOffer, forMovieAdmission } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { defaultSettings } from "@podible/application/settings";
import { searchInventory } from "../../src/media/indexer-discovery";
import { runSearchBatch } from "../../src/library/service";
import { searchTvReleases } from "../../src/tv/indexers";
import { libraryFormats } from "@podible/application/formats";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { queueMovieAcquisition } from "../../src/movies/service";
import { crossSeedOffer } from "../../src/media/cross-seed";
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
    const tv = await searchTvReleases(offline,{title:"Show"},"Show");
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
    expect(repo.movies.canInterruptDownload(transfer.id,acquisition.id)).toBe(true);
    const inspect = client.inspect.bind(client);
    let joined = false;
    client.inspect = async current => {
      const seen = await inspect(current);
      if (!joined && fixture.stats.searches > 1 && current.nativeId === ref.nativeId) {
        const {targetId} = repo.movies.request(s.user.id,fixtureMovie,{
          ...policy,minimumPreferenceGain:policy.minimumPreferenceGain+1,
        });
        const other = queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial").acquisition;
        repo.movies.bindDownload(other.id,ref,original.location,first.key);
        joined = true;
      }
      return seen;
    };
    original.polls += 600;
    const run = repo.jobs.getJobExecution(acquisition.job_id!)!.run_id;
    s.db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(run);
    await tick();
    expect(joined).toBe(true);
    expect(repo.movies.canInterruptDownload(transfer.id,acquisition.id)).toBe(false);
    expect(original.resumed).toBe(true);
    expect(fixture.stats).toMatchObject({quiesces:0,removals:0,rechecks:0});
  } finally { await s.close(); }
});

test("local fulfillment skips search but an upgrade still downloads and reuses saved matches", async () => {
  const s = await movieLibrary();
  try {
    const {repo,fixture} = s, {stats,services} = fixture;
    const tick = operationDispatcher(s.context);
    const first = fixture.addOffer("first",1280);
    const initial = s.enqueue();
    await tick();
    repo.operations.signalTransfers("torrent:"+first.infoHash);
    await tick();
    const version = repo.movies.importedVersion(initial.id);
    expect(version).toBeGreaterThan(0);
    const second = repo.movies.request(s.user.id, fixtureMovie, {
      ...policy, minimumPreferenceGain:policy.minimumPreferenceGain + 1,
    });
    expect(second.targetId).not.toBe(s.request.targetId);
    const local = queueMovieAcquisition(forMovieAdmission(repo), second.targetId, "initial").acquisition;
    await tick();
    expect(repo.jobs.getJobStatus(local.job_id!)).toBe("succeeded");
    expect(repo.movies.target(second.targetId)?.active_version_id).toBe(version);
    expect(stats).toMatchObject({searches:1,snatches:1});
    const better = fixture.addOffer("better",1920);
    const copy = {...better,key:"saved",provider:"Other",url:"https://other.invalid/copy"};
    const select = services.decider.select;
    const search = services.search;
    services.search = async (...args) => ({...await search(...args),offers:[better,copy]});
    services.decider.select = async input => ({...await select(input),matchingOffers:[copy]});
    const upgrade = s.enqueue("upgrade");
    await tick();
    repo.operations.signalTransfers("torrent:"+better.infoHash);
    await tick();
    expect(repo.jobs.getJobStatus(upgrade.job_id!)).toBe("succeeded");
    expect(repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(version!);
    expect(repo.movies.target(second.targetId)?.active_version_id).toBe(version);
    expect(stats).toMatchObject({searches:2,snatches:2});
    const [receipt] = repo.crossSeed.receipts();
    expect(receipt?.origin).toBe("acquisition-search");
    expect(crossSeedOffer(forCrossSeedOffer(repo),receipt!.command)).toMatchObject(copy);
    await tick();
    expect(repo.crossSeed.receipt(receipt!.command.operationId)?.outcome?.kind).toBe("skipped");
    expect(stats).toMatchObject({searches:2,snatches:2});
  } finally { await s.close(); }
});
