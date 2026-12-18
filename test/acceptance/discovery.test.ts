import { expect, test } from "bun:test";
import { defaultSettings } from "../../src/settings";
import { searchInventory } from "../../src/media/indexer-discovery";
import { runSearchBatch } from "../../src/library/service";
import { searchTvReleases } from "../../src/tv/indexers";
import { libraryFormats } from "../../src/media/formats";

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
