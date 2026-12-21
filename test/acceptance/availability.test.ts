import {
  forGetBookTranscriptStatus, forMovieAdmission, forReconcileBookStorage, forStateRead,
  forTranscriptReads, forTvAdmission,
} from "../fixtures/inputs";
import { expect, test,spyOn } from "bun:test";
import { promises as fs } from "node:fs";
import { threeVolumes } from "../fixtures/three-volumes";
import { join } from "node:path";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { queueMovieAcquisition } from "../../src/movies/service";
import { queueTvSeasons } from "../../src/tv/acquisition-input";
import { acquisitionLatencyPrometheus } from "../../src/media/acquisition-latency";
import { PlexMovieLibrary } from "../../src/media/plex-library";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/pressure";
import { createFixtureMovieServices,fixtureMovie } from "../fixtures/movie-services";
import { catalog,fixtureServices } from "../fixtures/tv-services";
import { getBookTranscriptStatus, loadStoredManifestationTranscriptPayload } from "../../src/library/chapter-analysis";
import { reconcileBookStorage } from "../../src/library/book-publication";
import { createPodibleFetchHandler } from "../../src/http";
import { hashSessionToken } from "../../src/auth";

test("the same reader URL keeps paid work through a move but never serves it for replacement audio",async()=>{
  using f=threeVolumes();
  const {repo,book}=f;
  const source=join(f.root,"original.m4b");
  const transcript=join(f.root,"paid.json");
  await fs.writeFile(source,"original");
  await fs.utimes(source,1,1);
  const {id}=repo.assets.addManifestation({bookId:book.id,kind:"audio"});
  const asset=repo.assets.addAsset({bookId:book.id,manifestationId:id,kind:"single",mime:"audio/mp4",totalSize:8,durationMs:1000,
    files:[{path:source,size:8,start:0,end:7,durationMs:1000}]});
  const {currentFingerprint}=await getBookTranscriptStatus(forGetBookTranscriptStatus(repo),book.id,{apiKeyConfigured:true,manifestationId:id});
  expect(currentFingerprint).toBeTruthy();
  await fs.writeFile(transcript,JSON.stringify({text:"original transcript",words:[]}));
  repo.chapters.saveTranscript({manifestationId:id,source:"whisper_transcript",status:"succeeded",algorithmVersion:"fixture",
    fingerprint:currentFingerprint!,transcriptPath:transcript});
  repo.identity.createSession(f.reader.id,hashSessionToken("reader"),new Date(Date.now()+60000).toISOString());
  const read=()=>createPodibleFetchHandler(f.repo.db,Date.now())(new Request("http://localhost/transcripts/m/"+id+".json",
    {headers:{cookie:"podible_session=reader"}}));
  expect((await read()).status).toBe(200);
  expect((await reconcileBookStorage(forReconcileBookStorage(repo),f.root)).adopted).toBe(1);
  f.reopen();
  expect(await (await read()).json()).toMatchObject({text:"original transcript"});
  const file=f.repo.assets.getAssetFiles(asset.id)[0]!;
  expect(file.path).not.toBe(source);
  const other=join(f.root,"other.m4b");
  await fs.writeFile(other,"replaced");
  await fs.rename(other,file.path);
  expect((await read()).status).toBe(404);
  expect(await loadStoredManifestationTranscriptPayload(forTranscriptReads(f.repo),id)).toBeNull();
  expect(f.repo.jobs.listJobsByType("chapter_analysis")).toHaveLength(0);
  expect(await fs.readFile(transcript,"utf8")).toContain("original transcript");
});

test("a busy reader waits for the same file across restart without spending a download retry",async()=>{
  using f=threeVolumes();
  await f.one(0,"manual");
  f.complete(0);
  const access=fs.access.bind(fs);
  const blocked=spyOn(fs,"access").mockImplementation(async (file,mode)=>{
    if(String(file).startsWith(f.root) && mode===fs.constants.R_OK)
      throw Object.assign(new Error("Reader storage busy"),{code:"EBUSY"});
    return access(file,mode);
  });
  try {
    await f.tick();
    expect(f.op(0)).toMatchObject({status:"waiting",failures:0,stage:"inspect"});
    expect(f.repo.assets.editions(f.book.id).ebook).toBeFalsy();
  } finally {blocked.mockRestore();}
  f.reopen();
  f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[f.op(0).id]);
  await f.tick();
  expect(f.repo.assets.editions(f.book.id).ebook).toBeTruthy();
  expect(f.client.adds).toEqual([f.hashes[0]!]);
});

test("a denied reader file fails verification instead of publishing or endlessly waiting",async()=>{
  using f=threeVolumes();
  await f.one(0,"manual");
  f.complete(0);
  const access=fs.access.bind(fs);
  const denied=spyOn(fs,"access").mockImplementation(async (file,mode)=>{
    if(String(file).startsWith(f.root) && mode===fs.constants.R_OK)
      throw Object.assign(new Error("Reader access denied"),{code:"EACCES"});
    return access(file,mode);
  });
  try {
    await expect(f.tick()).rejects.toThrow("Book files changed before import");
    expect(f.op(0).failures).toBe(1);
    expect(f.repo.assets.editions(f.book.id).ebook).toBeFalsy();
    expect(f.client.adds).toHaveLength(1);
  } finally {denied.mockRestore();}
});

test("Plex finding the old path cannot publish a new copy before or after restart",async()=>{
  await using f=await fixture();
  const {services,addOffer,stats}=createFixtureMovieServices(f.settings.movies.managedRoot);
  const {targetId}=f.repo.movies.request(f.user.id,fixtureMovie,defaultVideoQualityPolicy);
  const active=()=>f.repo.movies.target(targetId)!.active_version_id;
  let reads=0,scans=0;
  let visible:string[]=[],expected:string[]=[];
  const server=Bun.serve({hostname:"127.0.0.1",port:0,fetch(request){
    const path=new URL(request.url).pathname;
    if(path==="/library/sections") return Response.json({MediaContainer:{Directory:[{key:"4"}]}});
    if(path.endsWith("/refresh")){scans++;return new Response();}
    if(!path.endsWith("/all")) return new Response(null,{status:404});
    reads++;
    // The file is indexed while Plex is still generating thumbnails.
    return Response.json({MediaContainer:{refreshing:true,Metadata:[{Guid:[{id:"tmdb://"+fixtureMovie.tmdbId}],
      Media:[{Part:visible.map(file=>({file}))}]}]}});
  }});
  try {
    const plex=new PlexMovieLibrary({url:server.url.href,token:"fixture",sectionId:"4"});
    services.timing={...services.timing,plexAttempts:10,plexRetryMs:5000};
    services.library={scan:()=>plex.scan(),async verify(movie,paths){
      if (!reads) visible=paths;
      expected=paths;
      return plex.verify(movie,paths);
    }};
    const hashes:string[]=[];
    const nextRead=async()=>{
      const before=reads;
      const tick=operationDispatcher({...f.context,movieServices:services});
      for(let i=0;i<16&&before===reads;i++){
        f.repo.operations.signalPublications("plex:4");
        for(const hash of hashes) f.repo.operations.signalTransfers("torrent:"+hash);
        f.db.run("UPDATE operations SET due_ms=0 WHERE status='ready'");
        await tick();
      }
      expect(reads,JSON.stringify(f.repo.jobs.listJobsByType("movie_acquire").map(job=>[job.status,job.error]))).toBe(before+1);
    };
    hashes.push(addOffer("original",1280).infoHash!);
    queueMovieAcquisition(forMovieAdmission(f.repo),targetId,"initial");
    await nextRead();
    const old=active();
    expect(old).toBeTruthy();
    hashes.push(addOffer("upgrade",1920).infoHash!);
    queueMovieAcquisition(forMovieAdmission(f.repo),targetId,"upgrade");
    await nextRead();
    const staged=f.repo.movies.publications()[0]!.version_id;
    expect(expected).not.toEqual(visible);
    expect(active()).toBe(old);
    await f.reopen();
    await nextRead();
    expect(active()).toBe(old);
    visible=expected;
    await nextRead();
    expect(active()).toBe(staged);
    expect(f.repo.movies.publications()).toEqual([]);
    expect(stats.snatches).toBe(2);
    expect(scans).toBe(1);
  } finally {server.stop(true);}
});

test("movie and episode batch latency include Plex verification and survive restart",async()=>{
  await using f = await fixture();
  const root=join(f.root,"tv");
  f.settings.tv.managedRoot=root;
  f.settings.tv.plexViewPath="/fixture/tv";
  f.repo.settings.updateSettings(f.settings);
  const movie=createFixtureMovieServices(f.settings.movies.managedRoot);
  const tv=fixtureServices(root);
  const show=catalog(),keys=show.episodes.slice(0,3).map(e=>e.key);
  const film=f.repo.movies.request(f.user.id,fixtureMovie,defaultVideoQualityPolicy);
  const season=f.repo.tv.request(f.user.id,show,defaultVideoQualityPolicy,keys);
  const hashes=[movie.addOffer("film",1920),tv.addPack("episodes",keys)].map(o=>o.infoHash!);
  queueMovieAcquisition(forMovieAdmission(f.repo),film.targetId,"initial");
  queueTvSeasons(forTvAdmission(f.repo),season.requestId);
  const metric=(media:string,stat:string,phase="complete_to_ready")=>{
    const prefix='podible_acquisition_latency_seconds_'+stat+'{media="'+media+'",phase="'+phase+'"} ';
    return Number(acquisitionLatencyPrometheus(forStateRead(f.repo)).split("\n").find(line=>line.startsWith(prefix))?.slice(prefix.length));
  };
  const samples=new Map<string,number>();
  for(const [media,services] of [["movie",movie.services],["tv",tv.services]] as const){
    const inspect=services.client.inspect;
    services.client.inspect=async ref=>{
      const seen=await inspect(ref);
      if (!seen.complete) return seen;
      const start=samples.get(media)??Date.now();
      samples.set(media,start);
      return {...seen,completedAt:new Date(start).toISOString(),observedAt:new Date().toISOString()};
    };
    services.library.verify=async()=>{
      expect(metric(media,"count")).toBe(0);
      await Bun.sleep(40);
      return true;
    };
  }
  const tick=operationDispatcher({...f.context,movieServices:movie.services,tvServices:tv.services});
  for(let n=0;n<32 && (!f.repo.movies.target(film.targetId)?.active_version_id || f.repo.tv.activeEpisodes(season.targetId).length!==3);n++){
    for(const hash of hashes) f.repo.operations.signalTransfers("torrent:"+hash);
    await tick();
  }
  await f.reopen();
  expect(f.repo.movies.target(film.targetId)?.active_version_id).toBeTruthy();
  expect(f.repo.tv.activeEpisodes(season.targetId)).toHaveLength(3);
  for(const [media,goal] of [["movie",12],["tv",20]] as const){
    expect(metric(media,"count")).toBe(1);
    const elapsed=metric(media,"sum");
    expect(elapsed).toBeCloseTo(metric(media,"sum","complete_to_publish")+metric(media,"sum","publish_to_ready"),3);
    expect(metric(media,"sum","publish_to_ready")).toBeGreaterThanOrEqual(0.035);
    expect(elapsed).toBeLessThan(goal);
    console.info(`Local ${media}: ${elapsed}s from completion to verified, goal ${goal}s (simulated Plex)`);
  }
});
