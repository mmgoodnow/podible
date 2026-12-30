import { videoClock, videoProviders } from "../fixtures/video-providers";
import { forBookAdmission, forMovieAdmission } from "../fixtures/inputs";
import {expect,test,spyOn} from "bun:test";
import {join} from "node:path";
import {openDatabase} from "../../src/db";
import { testStores } from "../fixtures/stores";
import {defaultVideoQualityPolicy} from "@podible/video/quality";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";
import * as service from "../../src/library/service";
import {movieLibrary} from "../fixtures/movie-library";
import {catalog,fixtureServices} from "../fixtures/tv-services";
import {threeVolumes} from "../fixtures/three-volumes";
import { registrationFor } from "../../src/runtime/lifecycle-readers";
import { bookProviders } from "../fixtures/book-providers";
import { queueMovieAcquisition } from "../../src/movies/service";

test("invented primary releases cannot download and bad optional copies never veto a real release", async()=>{
  // A reader can interpret a listing but cannot invent its identity. The
  // second tracker advertises the same work but labels its copy a sample.
  async function verify(format:string, invented:boolean, tick:()=>Promise<boolean>) {
    const {reader}=registrationFor(format);
    const read=reader.readListings;
    using observed=spyOn(reader,"readListings").mockImplementation(input=>{
      expect(input.listings).toHaveLength(2);
      const result=read(input);
      const sample=input.listings.find(row=>row.title.endsWith(" Sample"))!;
      expect(result.results.find(r=>r.listing===sample.id)).toMatchObject({
        prospects:[],conflicts:[{reason:"extra-or-archive"}],
      });
      const primary=result.results.find(row=>row.listing!==sample.id)!;
      expect(primary.prospects.length).toBeGreaterThan(0);
      if (!invented) return result;
      return {...result,results:[{...primary,listing:"not-listed"},...result.results.filter(row=>row!==primary)]};
    });
    if (invented) await expect(tick()).rejects.toThrow("Receipt does not match reserved action read-listings");
    else expect(await tick()).toBe(true);
    expect(observed).toHaveBeenCalledTimes(1);
  }
  for (const invented of [true,false]) {
    const movie=await movieLibrary();
    try {
      using ports=movie.providers();
      const real=movie.fixture.addOffer("real",1280);
      const other=movie.fixture.addOffer("other",1280,false,undefined,real.title+" Sample");
      other.provider="Other";
      movie.enqueue();
      await verify("movie",invented,operationDispatcher(movie.context));
      expect([...movie.fixture.downloads.keys()]).toEqual(invented?[]:[real.infoHash!]);
      expect(movie.repo.crossSeed.receipts()).toEqual([]);
    } finally {await movie.close();}

    {
      using f=threeVolumes();
      const root=join(f.root,"tv");
      const tv=fixtureServices(root);
      using ports=videoProviders({tv:tv.services,entry:()=>f.repo.tv.entries()[0]!});
      f.settings.tv={...f.settings.tv,managedRoot:root,plexViewPath:"/data/views/plex/tv"};
      f.repo.settings.updateSettings(f.settings);
      const entry=catalog(),keys=[entry.episodes[0]!.key];
      const real=tv.addRelease("real",keys);
      Object.assign(tv.addRelease("other",keys),{provider:"Other",title:real.title+" Sample"});
      const request=f.repo.tv.request(f.reader.id,entry,defaultVideoQualityPolicy,keys);
      f.repo.jobs.admit({ kind:"tv",requestId:request.requestId,reason:"initial",seasons:true });
      await verify("tv",invented,operationDispatcher({db:f.db,getSettings:()=>f.settings,tvServices:tv.services}));
      expect([...tv.downloads.keys()]).toEqual(invented?[]:[real.infoHash!]);
      expect(f.repo.crossSeed.receipts()).toEqual([]);
    }

    using book=threeVolumes();
    using ports=bookProviders(book.client,()=>[book.parts[0]!,{
      ...book.parts[1]!,title:book.parts[0]!.title+" Sample",provider:"Other",
    }]).ports();
    service.admitBookFormats(forBookAdmission(book.repo),book.book.id,["ebook"]);
    await verify("ebook",invented,operationDispatcher({db:book.db,getSettings:()=>book.settings}));
    const expected=invented?[]:[book.hashes[0]!];
    expect(book.client.adds).toEqual(expected);
    expect(book.repo.bookReleases.forBook(book.book.id).map(row=>row.info_hash)).toEqual(expected);
    expect(book.repo.crossSeed.receipts()).toEqual([]);
  }
});

test("automatic alternatives stop at three across restart while manual selection never substitutes",async()=>{
  for(const fixed of [false,true]){
    const s=await movieLibrary();
    try {
      using ports = s.providers();
      const {services,stats}=s.fixture;
      const choices=["alpha","bravo","gamma","delta"].map(key=>s.fixture.addOffer(key,1920));
      for(const offer of choices) offer.sizeBytes=null;
      const settings=s.repo.settings.ensureSettings();
      settings.movies.maximumReleaseBytes=10;
      s.repo.settings.updateSettings(settings);
      const row=fixed ? queueMovieAcquisition(forMovieAdmission(s.repo),s.request.targetId,"initial",choices[0]).acquisition : s.enqueue("initial",3);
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
        db.run("UPDATE operations SET due_ms=0 WHERE id=?",["acquisition:movie:"+row.id]);
        await operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings()})();
      }
      // Equal candidates are ordered by stable release ID, independent of provider order.
      expect(fetched).toEqual(fixed?["alpha"]:["alpha","bravo","bravo","delta"]);
      expect(stats.snatches).toBe(0);
      const last=s.repo.movies.events(s.request.targetId).at(-1);
      expect(last?.stage).toBe("blocked");
      expect(last?.message).toContain(fixed ? "Choose another release" : "attempts exhausted");
      expect(s.repo.movies.acquisition(row.id)?.finished_at).toBeTruthy();
      expect(s.repo.operations.get("acquisition:movie:"+row.id)?.status).toBe("done");
      const retry=queueMovieAcquisition(forMovieAdmission(s.repo),s.request.targetId,"initial");
      expect(retry.shared).toBe(false);
      expect(retry.acquisition.id).not.toBe(row.id);
    } finally {await s.close();}
  }
});

test("a smaller release limit during add preflight rejects the fixed choice once and allows a new request",async()=>{
  const s=await movieLibrary();
  try {
    using ports=s.providers();
    const offer=s.fixture.addOffer("selected",1920);
    const client=s.fixture.services.client;
    const inspect=client.inspect;
    let probes=0;
    client.inspect=async(...args)=>{
      probes++;
      const settings=s.repo.settings.ensureSettings();
      settings.movies.maximumReleaseBytes=10;
      s.repo.settings.updateSettings(settings);
      return inspect(...args);
    };
    const start=()=>queueMovieAcquisition(forMovieAdmission(s.repo),s.request.targetId,"initial",offer);
    const original=start();
    await operationDispatcher(s.context)();
    expect(s.repo.operations.get("acquisition:movie:"+original.acquisition.id)?.status).toBe("done");
    expect(probes).toBe(1);
    expect(s.fixture.stats).toMatchObject({searches:0,snatches:0});
    const settings=s.repo.settings.ensureSettings();
    settings.movies.maximumReleaseBytes=1000;
    s.repo.settings.updateSettings(settings);
    client.inspect=inspect;
    const retried=start();
    expect(retried.shared).toBe(false);
    await operationDispatcher(s.context)();
    expect(s.fixture.stats).toMatchObject({searches:0,snatches:1});
  } finally {await s.close();}
});

test("an empty search keeps its rejection budget until a fourth candidate arrives after restart",async()=>{
  const s=await movieLibrary();
  try {
    using ports=s.providers();
    using clock=videoClock(s.db);
    const {services,stats}=s.fixture;
    for (const id of ["alpha","bravo","charlie"]) s.fixture.addOffer(id,1920).sizeBytes=null;
    const settings=s.repo.settings.ensureSettings();
    settings.movies.maximumReleaseBytes=10;
    s.repo.settings.updateSettings(settings);
    const fetch=services.fetchMetainfo;
    const fetched:string[]=[];
    services.fetchMetainfo=async(offer,...args)=>{
      fetched.push(offer.key);
      return fetch(offer,...args);
    };
    const row=s.enqueue();
    const id="acquisition:movie:"+row.id;
    expect(await operationDispatcher(s.context)()).toBe(true);
    expect(s.repo.operations.get(id)).toMatchObject({status:"waiting",state_json:expect.stringContaining("retry")});
    expect(fetched).toEqual(["alpha","bravo","charlie"]);
    s.fixture.addOffer("fourth",1920,false,undefined,undefined,Buffer.from("small"));
    using db=openDatabase(join(s.root,"app.sqlite"));
    const repo=testStores(db);
    clock.advance(db);
    expect(await operationDispatcher({...s.context,db:repo.db,getSettings:()=>repo.settings.ensureSettings()})()).toBe(true);
    expect(repo.operations.get(id)).toMatchObject({status:"done",failures:0});
    expect(repo.movies.events(s.request.targetId).at(-1)?.message).toContain("attempts exhausted");
    expect(fetched).toEqual(["alpha","bravo","charlie"]);
    expect(stats).toMatchObject({searches:2,snatches:0});
  } finally {await s.close();}
});
