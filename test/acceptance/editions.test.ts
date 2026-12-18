import { expect,test } from "bun:test";
import { realpath } from "node:fs/promises";
import { join } from "node:path";
import { itemKey } from "@podible/engine/item";
import { movieRoots } from "../../src/movies/acquisition-input";
import { movieViewEntries } from "../../src/movies/publication";
import { executeMethod } from "../../src/rpc/framework";
import { movieRequestsRouter,moviesRouter } from "../../src/rpc/movies-router";
import type { RpcContext } from "../../src/rpc/shared";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/pressure";
import { createFixtureMovieServices,fixtureMovie } from "../fixtures/movie-services";

test("four movie copies keep their own cut and resolution when one gets a proper encode",async()=>{
  await using f = await fixture();
  const {managedRoot,plexViewPath}=f.settings.movies;
  const {services,addOffer,stats}=createFixtureMovieServices(managedRoot);
  const roots=movieRoots(managedRoot,plexViewPath);
  const ctx=():RpcContext=>({repo:f.repo,startTime:Date.now(),request:new Request("https://podible.invalid/rpc"),
    session:{user_id:f.user.id,is_admin:1} as RpcContext["session"],movieServices:services});
  const finish=async(id:number)=>{
    const tick=operationDispatcher({...f.context,movieServices:services});
    for(let i=0;i<20 && f.repo.getJobStatus(id)!=="succeeded";i++){
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[f.repo.getJobExecution(id)!.run_id]);
      await tick();
    }
    expect(f.repo.getJobStatus(id),f.repo.getJob(id)?.error??"").toBe("succeeded");
  };
  const originals=[];
  for(const cut of ["theatrical","extended"]) for(const resolution of [1080,2160] as const){
    addOffer(cut+resolution,resolution===1080?1920:3840,false,{cut,proper:false});
    const {request}=await executeMethod(moviesRouter.routes.request,ctx(),{tmdbId:fixtureMovie.tmdbId,version:{cut,resolution}});
    await finish(request.job!.id);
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
  const upgrade=await executeMethod(movieRequestsRouter.routes.checkUpgrade,ctx(),{requestId:selected.request.id});
  await finish(upgrade.request.job!.id);
  expect(stats.snatches).toBe(5);
  for(const row of originals){
    const current=f.repo.movies.target(row.request.targetId)!.active_version_id!;
    expect(current===row.version).toBe(row!==selected);
    expect(f.repo.movies.version(current)?.facts).toMatchObject({cut:row.cut,height:row.resolution,proper:row===selected});
    expect(f.repo.itemJobs.store.item(row.item).active).toBe("movie:"+current);
  }
  const entries=movieViewEntries(f.repo.movies,roots);
  expect(entries).toHaveLength(4);
  for(const entry of entries) expect(await realpath(join(roots.viewRoot,entry.relativePath))).toBe(entry.contentPath);
});
