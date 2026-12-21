import { forBookAdmission, forTvAdmission } from "../fixtures/inputs";
import {expect,test,spyOn} from "bun:test";
import {join} from "node:path";
import {openDatabase} from "../../src/db";
import { testStores } from "../fixtures/stores";
import {defaultVideoQualityPolicy} from "@podible/video/quality";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";
import * as service from "../../src/library/service";
import {queueTvSeasons} from "../../src/tv/acquisition-input";
import {movieLibrary} from "../fixtures/movie-library";
import {catalog,fixtureServices} from "../fixtures/tv-services";
import {threeVolumes} from "../fixtures/three-volumes";
import {model} from "../fixtures/model";

test("invented primary releases cannot download and bad optional copies never veto a real release", async()=>{
  for (const invented of [true,false]) {
    const movie=await movieLibrary();
    try {
      const {services,stats}=movie.fixture;
      const real=movie.fixture.addOffer("real",1280);
      const bad={...real,key:"not-listed",infoHash:"0".repeat(40)};
      const select=services.decider.select;
      services.decider.select=async input=>({...await select(input),offerKey:invented?bad.key:real.key,matchingOffers:[bad]});
      movie.enqueue();
      const tick=operationDispatcher(movie.context);
      if (invented) await expect(tick()).rejects.toThrow("unknown release");
      else await tick();
      expect(stats.snatches).toBe(invented?0:1);
      expect(movie.repo.crossSeed.receipts()).toEqual([]);
    } finally {await movie.close();}

    using f=threeVolumes();
    const root=join(f.root,"tv");
    const tv=fixtureServices(root);
    f.settings.tv={...f.settings.tv,managedRoot:root,plexViewPath:"/data/views/plex/tv"};
    f.settings.agents.apiKey="fixture";
    f.repo.settings.updateSettings(f.settings);
    const entry=catalog(),keys=[entry.episodes[0]!.key];
    const real=tv.addRelease("real",keys);
    const bad={...real,key:"not-listed",infoHash:"0".repeat(40)};
    const decider=tv.services.decider;
    tv.services.decider=(...args)=>({...decider(...args),select:async()=>({
      offer:invented?bad:real,reason:"fixture",matchingOffers:[bad],
    })});
    const request=f.repo.tv.request(f.reader.id,entry,defaultVideoQualityPolicy,keys);
    queueTvSeasons(forTvAdmission(f.repo),request.requestId);
    const tick=operationDispatcher({db: f.repo.db,getSettings:()=>f.settings,tvServices:tv.services});
    if (invented) await expect(tick()).rejects.toThrow("unknown release");
    else await tick();
    expect(tv.stats.snatches).toBe(invented?0:1);
    expect(f.repo.crossSeed.receipts()).toEqual([]);

    using book=threeVolumes();
    book.settings.agents.apiKey="fixture";
    book.repo.settings.updateSettings(book.settings);
    const search=spyOn(service,"runSearchBatch").mockResolvedValue({results:book.parts.map(({torrentBytes,...part})=>({
      ...part,guid:part.providerGuid,title:"Three volumes An Author English "+part.title+" PDF",mediaType:"ebook" as const,
      sizeBytes:100,seeders:1,leechers:0,raw:{}})),failures:[]});
    try {
      const review=model([{primaryQuery:"Three volumes An Author",alternateQuery:null},
        {selections:[{parts:[invented?99:0],matchingIndexes:[[98]]}],confidence:1,reason:"fixture"}]);
      service.admitBookFormats(forBookAdmission(book.repo),book.book.id,["ebook"]);
      const run=operationDispatcher({db: book.repo.db,getSettings:()=>book.settings,bookTorrentClient:book.client,modelProvider:review.provider,onLog(){}});
      expect(await run()).toBe(true);
      expect(review.calls).toHaveLength(2);
      const expected = invented ? [] : [book.hashes[0]!];
      expect(book.client.adds).toEqual(expected);
      expect(book.repo.bookReleases.forBook(book.book.id).map(row => row.info_hash)).toEqual(expected);
      expect(book.repo.crossSeed.receipts()).toEqual([]);
    } finally {search.mockRestore();}
  }
});

test("automatic alternatives stop at three across restart while manual selection never substitutes",async()=>{
  for(const fixed of [false,true]){
    const s=await movieLibrary();
    try {
      const {services,stats}=s.fixture;
      const choices=["alpha","bravo","gamma","delta"].map(key=>s.fixture.addOffer(key,1920));
      for(const offer of choices) offer.sizeBytes=null;
      const settings=s.repo.settings.ensureSettings();
      settings.movies.maximumReleaseBytes=10;
      s.repo.settings.updateSettings(settings);
      const row=s.enqueue("initial",3);
      if(fixed) s.repo.movies.decision(row.id,{manualOffer:choices[0]});
      const fetched:string[]=[];
      const fetch=services.fetchMetainfo;
      services.fetchMetainfo=async (offer,...args)=>{
        fetched.push(offer.key);
        if(fetched.length===2) throw new Error("interrupted after ranking");
        return fetch(offer,...args);
      };
      const tick=operationDispatcher(s.context);
      if(fixed) await tick();
      else {
        await expect(tick()).rejects.toThrow("interrupted after ranking");
        using db=openDatabase(join(s.root,"app.sqlite"));
        const repo=testStores(db);
        db.run("UPDATE operations SET due_ms=0 WHERE id=?",[repo.jobs.getJobExecution(row.job_id!)!.run_id]);
        await operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings()})();
      }
      expect(fetched).toEqual(fixed?["alpha"]:["alpha","bravo","bravo","gamma"]);
      expect(stats.snatches).toBe(0);
      const last=s.repo.movies.events(s.request.targetId).at(-1);
      expect(last?.stage).toBe("blocked");
      expect(last?.message).toContain(fixed ? "Choose another release" : "attempts exhausted");
    } finally {await s.close();}
  }
});
