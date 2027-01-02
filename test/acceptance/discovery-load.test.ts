import {expect, spyOn, test} from "bun:test";
import {recording} from "../fixtures/three-volumes";
import {forBookAdmission} from "../fixtures/inputs";
import {bookProviders, bookTorrent} from "../fixtures/book-providers";
import {silentMp3} from "../mocks/book-torrent";
import {admitBookFormats} from "../../src/library/service";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";

// Hold a real assistance request at its transport. Repeated feed pages
// should reach the client without a model answer or another search.
test("a continuing RSS stream interrupts pending assistance and starts each clear release promptly", async()=>{
  using f=recording();
  const source={name:"Fixture",baseUrl:"https://fixture.invalid/api",apiKey:"fixture"};
  f.settings.agents.apiKey="fixture";
  f.settings.torznab=[source];
  f.repo.settings.updateSettings(f.settings);
  const bytes=silentMp3();
  const trials=["Amber","Copper","Ivory","Hazel","Ruby","Emerald","Opal","Silver"].map(color=>{
    const title="The "+color+" Tree in the Grove";
    const listing=title+" by J Lane [English / MP3]";
    return {title,short:bookTorrent(listing,color+"TreeGrove.mp3",bytes),
      clear:bookTorrent(listing,title+".mp3",bytes)};
  });
  let wave=-1, available:ReturnType<typeof bookTorrent>[]=[];
  const io=bookProviders(f.client,()=>available);
  using ports=io.ports();
  let started=Promise.withResolvers<void>(),aborts=0;
  using network=spyOn(globalThis,"fetch").mockImplementation((async (_,init)=>{
    const signal=init?.signal;
    if (!signal) throw Error("Missing request cancellation");
    started.resolve();
    return new Promise<Response>((_,reject)=>signal.addEventListener("abort",()=>{
      if (signal.reason?.name === "AbortError") aborts++;
      reject(signal.reason);
    },{once:true}));
  }) as typeof fetch);
  const tick=operationDispatcher({db:f.db,getSettings:()=>f.settings,onLog(){},
    indexerFeedMediaSources:async media=>media==="audio"?[source]:[],
    indexerFeedGateway:{async page(_provider,media,offset=0){
      const results=Array.from({length:16},(_,i)=>{
        const match=i===15?trials[wave]?.clear:undefined;
        const guid=match?.providerGuid??"unrelated-"+wave+"-"+i;
        return {mediaType:media,guid,title:match?.title??"Unrelated "+wave+" "+i,
          provider:source.name,sizeBytes:bytes.length,url:match?.url??"https://fixture.invalid/"+guid,
          infoHash:match?.infoHash??null,seeders:1,leechers:0,raw:{}};
      });
      return {offset,count:results.length,total:results.length,results};
    }}});
  function poll(){f.repo.jobs.schedule({type:"indexer_feed_sync"});}
  poll();
  while(await tick()) {}
  const durations:number[]=[];
  for (const {title,short,clear} of trials) {
    wave++;
    const book=f.repo.catalog.createBook({title,author:"J Lane"});
    f.repo.catalog.recordRequest(book.id,f.reader.id);
    available=[short];
    started=Promise.withResolvers<void>();
    admitBookFormats(forBookAdmission(f.repo),book.id,["audio"]);
    const pending=tick();
    await Promise.race([started.promise,pending.then(()=>{throw Error("Expected pending assistance")})]);
    const searches=io.searches;
    available=[short,clear];
    const start=performance.now();
    poll();
    for (let i=0;i<20 && !f.client.adds.includes(clear.infoHash);i++) {
      if (!await tick()) await Bun.sleep(5);
    }
    expect(await pending).toBe(true);
    durations.push(performance.now()-start);
    expect(f.client.adds).toEqual(trials.slice(0,wave+1).map(t=>t.clear.infoHash));
    expect(io.searches).toBe(searches);
    expect(aborts).toBe(wave+1);
    while(await tick()) {}
  }
  expect(network).toHaveBeenCalledTimes(trials.length);
  console.log("RSS to accepted transfer, milliseconds",durations.map(Math.round));
  expect(Math.max(...durations)).toBeLessThan(5000);
},30_000);
