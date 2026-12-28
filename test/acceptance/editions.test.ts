import { videoClock, videoProviders } from "../fixtures/video-providers";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect,test } from "bun:test";
import { realpath } from "node:fs/promises";
import { join } from "node:path";
import { itemKey } from "@podible/engine/item";
import { movieRoots } from "../../src/movies/acquisition-input";
import { movieViewEntries } from "../../src/movies/publication";
import { movieRequestsRouter,moviesRouter } from "../../src/rpc/movies-router";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/pressure";
import { createFixtureMovieServices,fixtureMovie } from "../fixtures/movie-services";

test("four movie copies keep their own cut and resolution when one gets a proper encode",async()=>{
  await using f = await fixture();
  const {managedRoot,plexViewPath}=f.settings.movies;
  const {services,addOffer,stats}=createFixtureMovieServices(managedRoot);
  using ports = videoProviders({movie:services});
  const roots=movieRoots(managedRoot,plexViewPath);
  const token = rpcToken(f.repo, f.user.id);
  const ctx = () => rpcContext(f.repo, token, { movieServices: services });
  const finish=async(id:number)=>{
    using clock = videoClock(f.db);
    const tick=operationDispatcher({...f.context,movieServices:services});
    for(let i=0;i<20 && f.repo.jobs.getJobStatus(id)!=="succeeded";i++){
      clock.advance();
      await tick();
    }
    expect(f.repo.jobs.getJobStatus(id),f.repo.jobs.getJob(id)?.error??"").toBe("succeeded");
  };
  const originals=[];
  for(const cut of ["theatrical","extended"]) for(const resolution of [1080,2160] as const){
    addOffer(cut+resolution,resolution===1080?1920:3840,false,{cut,proper:false});
    const {request}=await ctx().execute(moviesRouter.routes.request, {tmdbId:fixtureMovie.tmdbId,version:{cut,resolution}});
    await finish(f.repo.jobs.acquisitionReceipt("movie:"+request.acquisition!.id));
    const target=f.repo.movies.target(request.targetId)!;
    const item=itemKey(f.repo.movies.demand(target).item);
    const version=target.active_version_id!;
    expect(f.repo.itemJobs.store.item(item).active).toBe("movie:"+version);
    originals.push({request,item,version,cut,resolution});
  }
  expect(new Set(originals.map(row=>row.item)).size).toBe(4);
  await f.reopen();
  const selected=originals[2]!;
  addOffer("corrected",1920,false,{cut:selected.cut,proper:true});
  const upgrade=await ctx().execute(movieRequestsRouter.routes.checkUpgrade, {requestId:selected.request.id});
  await finish(f.repo.jobs.acquisitionReceipt("movie:"+upgrade.request.acquisition!.id));
  expect(stats.snatches).toBe(5);
  for(const row of originals){
    const current=f.repo.movies.target(row.request.targetId)!.active_version_id!;
    expect(current===row.version).toBe(row!==selected);
    const facts=f.repo.movies.version(current)!.facts;
    expect(facts).toMatchObject({cut:row.cut,height:row.resolution});
    expect(facts.proper).toBe(row===selected ? true : null);
    expect(f.repo.itemJobs.store.item(row.item).active).toBe("movie:"+current);
  }
  const entries=movieViewEntries(f.repo.movies,roots);
  expect(entries).toHaveLength(4);
  for(const entry of entries) expect(await realpath(join(roots.viewRoot,entry.relativePath))).toBe(entry.contentPath);
});
