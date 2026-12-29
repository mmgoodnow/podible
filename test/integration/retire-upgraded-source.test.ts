import { expect, test, setSystemTime } from "bun:test";
import { randomUUID } from "node:crypto";
import { movieLibrary } from "../fixtures/movie-library";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { videoClock, videoProviders } from "../fixtures/video-providers";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { displacement, nextDisplaced } from "@podible/lifecycle/retirement";
import { privateRetirementDaemon } from "../../src/media/torrent-retirement-transmission";
import { retirementDigest } from "../../src/media/torrent-retirement-evidence";
import { readdirSync, statSync, realpathSync } from "node:fs";
import path from "node:path";
import { forScreenWithdrawal } from "../fixtures/inputs";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { requestGrace } from "@podible/engine/retention";

test.each(["withdrawn","renewed after reservation"] as const)(
  "engine upgrade and withdrawal retire only unmarked registrations (%s)", async mode => {
  const s = await movieLibrary();
  try {
    const {db,repo} = s, identity={id:randomUUID(),username:"fixture",password:"fixture"}, clientId = "transmission:" + identity.id;
    const {services,addOffer} = createFixtureMovieServices(s.root,clientId);
    using ports = videoProviders({ movie: services });
    using clock = videoClock(db);
    const tick = operationDispatcher({...s.context, movieServices: services});
    addOffer("first",1280);
    s.enqueue();
    await tick(); clock.advance(); await tick();
    const before = repo.movies.target(s.request.targetId)!.active_version_id;
    addOffer("second",1920);
    s.enqueue("upgrade");
    await tick(); clock.advance(); await tick();
    const after = repo.movies.target(s.request.targetId)!.active_version_id;
    const next = nextDisplaced(db,clientId,0)!;
    expect(next).toBeDefined();
    const pair = displacement(db,next,next.replacement)!;
    expect(after).toBeGreaterThan(before!);
    expect(db.query("SELECT key FROM app_state WHERE key LIKE 'tv-pack-retirement:%'").all()).toEqual([]);
    const records = new Map([pair.previous,pair.current].map((origin,index)=>{
      const row = repo.movies.torrent(clientId,origin.infoHash)!;
      const directory=path.join(s.root,"downloads",JSON.parse(row.location_json).relativePath);
      const files=readdirSync(directory).map(name=>{
        const length=statSync(path.join(directory,name)).size;
        return {name,length,bytesCompleted:length};
      });
      const totalSize=files.reduce((n,file)=>n+file.length,0);
      return [origin.infoHash,{id:index+10,hashString:origin.infoHash,downloadDir:directory,labels:["Podible Movies"],
        status:6,leftUntilDone:0,secondsSeeding:30*86400,totalSize,sizeWhenDone:totalSize,haveValid:totalSize,haveUnchecked:0,error:0,
        trackerStats:[{id:1,announce:"https://tracker.invalid/announce",hasAnnounced:true,lastAnnounceSucceeded:true,
          lastAnnounceTimedOut:false,lastAnnounceTime:Math.floor(Date.now()/1000),lastAnnounceResult:"Success"}],
        files,fileStats:files.map(()=>({wanted:true}))}];
    }));
    const removed:unknown[]=[];
    let verified=false,checks=0,withdrawn=false,renewals=0;
    const fetcher=Object.assign(async(_url:unknown,init?:RequestInit)=>{
      const {method,arguments:args}=JSON.parse(String(init?.body));
      if (method==="session-get") return Response.json({result:"success",arguments:{"session-id":"fixture-session-for-client"}});
      if (method==="torrent-get") {
        const row=records.get(args.ids[0]);
        if (row) row.trackerStats[0]!.lastAnnounceTime=Math.floor(Date.now()/1000);
        return Response.json({result:"success",arguments:{torrents:row ? [row] : []}});
      }
      expect(method).toBe("torrent-remove");
      removed.push(args);
      for (const [hash,row] of records) if (row.id===args.ids[0]) records.delete(hash);
      return Response.json({result:"success"});
    },{preconnect:fetch.preconnect}) as typeof fetch;
    const retirement={daemon:privateRetirementDaemon({readIdentity:()=>identity,fetcher}),readIdentityDigest:()=>retirementDigest(identity),
      afterCheckpoint:async(stage:string)=>{
        if (withdrawn && stage==="intent-committed" && mode==="renewed after reservation") {
          repo.movies.request(s.user.id,fixtureMovie,defaultVideoQualityPolicy);
          renewals++;
        }
      },
      movieLibrary:{verify:async (_movie:unknown,files:string[])=>{
        expect(db.inTransaction).toBe(false);
        expect(files).toHaveLength(1);
        expect(files[0]).toContain("/data/views/plex/movies/");
        checks++;
        return verified;
      }}};
    const run=operationDispatcher({...s.context,movieServices:services,stewardshipAdapters:{connection:null,retirement}});
    async function review() {
      const job=repo.jobs.schedule({type:"torrent_stewardship_collect",maxAttempts:1});
      for(let i=0;i<5 && repo.jobs.getJobStatus(job.id)==="queued";i++) await run();
      expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
    }
    await review();
    expect(removed).toEqual([]);
    expect(checks).toBeGreaterThan(0);
    verified=true;
    await review(); await review();
    expect(removed).toEqual([{ids:[10],"delete-local-data":false}]);
    expect(records.has(pair.current.infoHash)).toBe(true);
    expect(repo.movies.target(s.request.targetId)!.active_version_id).toBe(after);
    const selected=repo.movies.version(after!)!;
    const object=path.join(s.root,"objects",selected.files[0]!.relativePath);
    const inode=statSync(object).ino;
    const view=path.join(s.root,"views","plex","movies");
    const link=path.join(view,readdirSync(view,{recursive:true,encoding:"utf8"}).find(name=>name.endsWith(".mkv"))!);
    expect(realpathSync(link)).toBe(object);
    const at=Date.now();
    withdrawMediaRequest(forScreenWithdrawal(repo),"movies",s.request.requestId);
    withdrawn=true;
    const wake=repo.jobs.latestJobByType("torrent_stewardship_collect")!;
    expect(wake.status).toBe("queued");
    setSystemTime(at+requestGrace-1);
    await review();
    expect(removed).toHaveLength(1);
    setSystemTime(at+requestGrace+5000);
    for(let i=0;i<8 && repo.jobs.getJobStatus(wake.id)==="queued";i++) await run();
    expect(repo.jobs.getJobStatus(wake.id)).toBe("succeeded");
    if (mode==="withdrawn") {
      expect(removed[1]).toEqual({ids:[11],"delete-local-data":false});
      expect(records.size).toBe(0);
    } else {
      expect(renewals).toBe(1);
      expect(removed).toHaveLength(1);
      expect(records.has(pair.current.infoHash)).toBe(true);
      expect(repo.registrations.review({clientId,infoHash:pair.current.infoHash}).status).toBe("idle");
    }
    expect(statSync(object).ino).toBe(inode);
    expect(realpathSync(link)).toBe(object);
    expect(repo.movies.target(s.request.targetId)!.active_version_id).toBe(after);
  } finally { await s.close(); }
});
