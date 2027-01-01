import { expect, spyOn, test } from "bun:test";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { IndexerGateway, indexerGateway } from "../../src/media/indexer-gateway";
import * as offers from "../../src/media/offers";
import { videoClock } from "../fixtures/video-providers";
import { fixture } from "../fixtures/pressure";
import { scenario } from "../architecture/lifecycle-library";
import { external, presentFeed, release, sourceRow, type Offering } from "../architecture/lifecycle-client";
import { projectCatalog } from "../../src/runtime/persistence/engine-request";
import { registrationFor } from "../../src/runtime/lifecycle-readers";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import type { TvCatalogEntry } from "../../src/tv/types";

function series() {
  const entry = fixtureTvEntry();
  entry.title = "Code Geass";
  entry.aliases = ["Lelouch of the Rebellion"];
  entry.episodes = [entry.episodes[1]!,entry.episodes[4]!];
  for (const [i,ep] of entry.episodes.entries()) {
    ep.airDate = "2020-01-01";
    ep.numbering.push({ scheme:"tvdb:absolute",season:null,episode:null,absolute:i===0?1:13,source:"fixture" });
  }
  return entry;
}

function run(entry: TvCatalogEntry, index: number): TvCatalogEntry {
  const episode=entry.episodes[index]!;
  return { ...entry, key:"anidb:"+(index+1),title:index===0?"Code Geass":"Code Geass R2",
    aliases:index===0?["Rebellion"]:["Rebellion R2"],anime:true,episodes:[{...episode,
      numbering:[...episode.numbering,{scheme:"anidb",season:1,episode:1,absolute:null,source:"fixture"}]}] };
}

test("the native worker publishes an absolute episode and never its unrequested sibling",async()=>{
  await using f=await fixture();
  const app=await scenario(f,"native-tv-absolute");
  const entry=series();
  app.tv.setEntry(entry);
  const title="Code Geass - 13 [1080p]";
  await app.present([{title,media:"tv",path:"[Group]_Code_Geass_Ep13v2_[1080p].mkv",file:"video.mkv"}]);
  const {request}=await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[2]});
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(app.count("plex")).toBeGreaterThan(0);
  const selected=f.repo.tv.requestedEpisodeIds(request.requestId);
  expect(selected).toHaveLength(1);
  expect(f.repo.tv.episode(selected[0]!)?.key).toBe(entry.episodes[1]!.key);
  expect(app.active()).toEqual(["tv:"+request.targetId+":"+selected[0]]);
},20_000);

test("RSS routes a run alias to its exact catalog members without another search",async()=>{
  await using f=await fixture();
  const app=await scenario(f,"native-tv-scoped");
  const entry=series();
  app.tv.setEntry(entry);
  f.repo.tv.upsertEntry(run(entry,0));
  f.repo.tv.upsertEntry(run(entry,1));
  const title="Rebellion R2 - 01 [1080p]";
  const offer:Offering={title,media:"tv",path:title+".mkv",file:"video.mkv",visible:false};
  await app.present([offer]);
  const {request}=await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[2]});
  await app.run();
  expect(app.active()).toEqual([]);
  const searches=app.count("search");
  await presentFeed(f.root,"tv",[offer]);
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  expect(app.count("search")).toBe(searches);
  expect(app.count("accepted")).toBe(1);
  const selected=f.repo.tv.requestedEpisodeIds(request.requestId);
  expect(app.active()).toEqual(["tv:"+request.targetId+":"+selected[0]]);
},20_000);

test("stored numbering conflicts survive demand filtering and invalidate old readings",async()=>{
  await using f=await fixture();
  const entry=series();
  const saved=f.repo.tv.upsertEntry(entry);
  const item="tv:1:"+saved.episodes[1]!.id;
  const read=()=>projectCatalog(f.db,"tv:"+saved.id,"tv",[item]);
  const before=read();
  expect(before.searchOptions).toMatchObject({ids:{tvdbid:"700",tmdbid:"70"},coordinates:{tvdbid:{season:2,episode:1}}});
  expect(before.catalog.searches.map(q=>q.text)).toEqual(["Code Geass S02E01","Lelouch of the Rebellion"]);
  const {reader,readerVersion:version,schema}=registrationFor("tv");
  function inspect(title:string) {
    const {catalog}=read();
    return reader.readListings({catalog,key:{work:catalog.work,catalog:catalog.revision,format:"tv",
      schema,reader:version,kind:"listings",batch:"batch",revision:"1"},
      listings:[{id:"release",revision:"1",title,labels:[],foundBy:[{via:"manual",source:"fixture"}]}]}).results[0];
  }
  expect(inspect("Code Geass - 13 [1080p]").prospects[0]?.item).toBe(item);
  expect(inspect("Code Geass 2x01 [1080p]").prospects[0]?.item).toBe(item);
  expect(inspect("Code Geass S01E01 - 13 [1080p]").conflicts[0]?.reason).toBe("contradictory-labels");
  f.repo.tv.upsertEntry(run(entry,0));
  f.repo.tv.upsertEntry(run(entry,1));
  expect(read().catalog.revision).not.toBe(before.catalog.revision);
  expect(inspect("Code Geass - 13 [1080p]").prospects[0]?.item).toBe(item);
  expect(inspect("Code Geass R2 - 01 [1080p]").prospects[0]?.item).toBe(item);
  expect(inspect("Rebellion R2 - 01 [1080p]").prospects[0]?.item).toBe(item);
  const scoped=read();
  entry.episodes[0]!.numbering.push({scheme:"provider:scene-absolute",season:null,episode:null,absolute:13,source:"fixture"});
  entry.episodes[0]!.numbering.push({scheme:"provider:scene",season:2,episode:1,absolute:null,source:"fixture"});
  f.repo.tv.upsertEntry(entry);
  expect(read().catalog.revision).not.toBe(scoped.catalog.revision);
  for(const label of ["13","S02E01"]) {
    const result=inspect("Code Geass - "+label+" [1080p]");
    expect(result.prospects).toEqual([]);
    expect(result.unresolved[0]?.reason).toBe("ambiguous-number");
  }
  expect(read().catalog.itemSets?.find(g=>g.id.endsWith(":2"))?.items).toEqual([item]);
});

test("the worker uses provider coordinates and refreshes only the alias that found the release", async () => {
  await using f = await fixture();
  const app = await scenario(f,"coordinate-fallback");
  f.settings.torznab.push({name:"By ID",baseUrl:"https://by-id.invalid/api"});
  const entry = series();
  app.tv.setEntry(entry);
  const title = "Code Geass - 13 [1080p]";
  const candidate: Offering = {title,media:"tv",path:title+".mkv",file:"video.mkv",incomplete:true};
  await app.present([candidate]);
  await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[2]});
  using ports = external(f.root,"finish");
  using clock = videoClock(f.db);
  const row = sourceRow(f.root,candidate);
  const alias = entry.aliases[0]!;
  const queries: Record<string, string[]> = {};
  const gateway = new IndexerGateway(async url=>{
    const params = url.searchParams;
    if (params.get("t")==="caps") {
      const supported = url.hostname==="by-id.invalid" ? "tvdbid,season,ep" : "q";
      return new Response('<caps><searching><tv-search available="yes" supportedParams="'+supported+'"/></searching></caps>');
    }
    const query = params.get("q") ?? [params.get("t"),params.get("tvdbid"),params.get("season"),params.get("ep")].join("/");
    const history = queries[url.hostname] ??= [];
    history.push(query);
    if (query!==alias) return new Response("<rss><channel/></rss>");
    const link = row.url+(history.length===3?"?fresh":"");
    return new Response('<rss><channel><item><title>'+title+'</title><link>'+link+'</link><guid>'+row.guid+
      '</guid><size>'+row.sizeBytes+'</size><attr name="infohash" value="'+row.infoHash+'"/><attr name="seeders" value="1"/></item></channel></rss>');
  });
  using wire = spyOn(indexerGateway,"search").mockImplementation(gateway.search.bind(gateway));
  const urls: string[] = [];
  using metadata = spyOn(offers,"fetchReleaseMetainfo").mockImplementation(async offer=>{
    urls.push(offer.url);
    if (urls.length===1) throw new offers.MetainfoHttpError(429,60_000);
    if (urls.length===2) throw new offers.MetainfoHttpError(410,60_000);
    return release(f.root,candidate).meta;
  });
  const tick = () => operationDispatcher({db:f.db,getSettings:()=>f.settings})();
  expect(await tick()).toBe(true);
  expect(queries).toEqual({
    "by-id.invalid":["tvsearch/700/2/1","Code Geass S02E01"],
    "tracker.invalid":["Code Geass S02E01",alias],
  });
  expect(urls).toEqual([row.url]);
  clock.advance();
  expect(await tick()).toBe(true);
  expect(queries["tracker.invalid"]).toEqual(["Code Geass S02E01",alias,alias]);
  expect(queries["by-id.invalid"]).toHaveLength(2);
  expect(urls).toEqual([row.url,row.url,row.url+"?fresh"]);
  expect(app.count("accepted")).toBe(1);
},20_000);
