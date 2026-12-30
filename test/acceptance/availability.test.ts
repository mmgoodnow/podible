import { pendingVideo } from "../fixtures/video-state";
import { videoClock, videoProviders } from "../fixtures/video-providers";
import * as storage from "../../src/library/book-storage";
import {
  forGetBookTranscriptStatus, forMovieAdmission, forReconcileBookStorage, forStateRead,
  forTranscriptReads,
} from "../fixtures/inputs";
import { expect, test,spyOn } from "bun:test";
import { promises as fs } from "node:fs";
import { threeVolumes } from "../fixtures/three-volumes";
import { join } from "node:path";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { queueMovieAcquisition } from "../../src/movies/service";
import { acquisitionLatencyPrometheus, publicationPhasePrometheus } from "../../src/media/acquisition-latency";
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
  f.due(0);
  const blocked=spyOn(storage,"adoptBookContent").mockRejectedValue(
    Object.assign(new Error("Reader storage busy"),{code:"EBUSY"}));
  try {
    await f.tick();
    expect(f.op(0)).toMatchObject({status:"waiting",failures:0,stage:"run"});
    expect(f.repo.assets.editions(f.book.id).ebook).toBeFalsy();
  } finally {blocked.mockRestore();}
  f.reopen();
  f.due(0);
  await f.tick();
  expect(f.repo.assets.editions(f.book.id).ebook).toBeTruthy();
  expect(f.client.adds).toEqual([f.hashes[0]!]);
});

test("a denied reader file fails verification instead of publishing or endlessly waiting",async()=>{
  using f=threeVolumes();
  await f.one(0,"manual");
  f.complete(0);
  f.due(0);
  const denied=spyOn(storage,"adoptBookContent").mockRejectedValue(
    Object.assign(new Error("Reader access denied"),{code:"EACCES"}));
  try {
    await expect(f.tick()).rejects.toThrow("Reader access denied");
    expect(denied).toHaveBeenCalledTimes(1);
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
    // Plex keeps reporting the first scan as active across the retry deadlines.
    if(path==="/library/sections") return Response.json({MediaContainer:{Directory:[{key:"4",refreshing:scans>0}]}});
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
    using ports=videoProviders({movie:services});
    using clock=videoClock(f.db);
    const nextRead=async()=>{
      const before=reads;
      const tick=operationDispatcher({...f.context,movieServices:services});
      for(let i=0;i<16&&before===reads;i++){
        clock.advance(f.db);
        await tick();
      }
      expect(reads,JSON.stringify(f.repo.jobs.listJobsByType("acquisition").map(job=>[job.status,job.error]))).toBe(before+1);
    };
    addOffer("original",1280);
    queueMovieAcquisition(forMovieAdmission(f.repo),targetId,"initial");
    await nextRead();
    const old=active();
    expect(old).toBeTruthy();
    addOffer("upgrade",1920);
    queueMovieAcquisition(forMovieAdmission(f.repo),targetId,"upgrade");
    await nextRead();
    const staged=f.db.query<{id:number},[number]>("SELECT id FROM movie_version_keys WHERE id<>?").all(old!);
    expect(staged).toHaveLength(1);
    expect(expected).not.toEqual(visible);
    expect(active()).toBe(old);
    await f.reopen();
    await nextRead();
    expect(active()).toBe(old);
    visible=expected;
    await nextRead();
    expect(active()).toBe(staged[0]!.id);
    expect(pendingVideo(f.repo.movies)).toEqual([]);
    expect(stats.snatches).toBe(2);
    expect(scans).toBe(1);
  } finally {server.stop(true);}
});

function phaseCount(media:string,phase:string) {
  const prefix='podible_plex_publication_phase_seconds_count{media="'+media+'",phase="'+phase+'"} ';
  return Number(publicationPhasePrometheus().split("\n").find(line=>line.startsWith(prefix))?.slice(prefix.length));
}

test.each(["scan","verify"] as const)("the worker counts a failed Plex %s without reporting availability",async failure=>{
  await using f=await fixture();
  const {services,addOffer}=createFixtureMovieServices(f.settings.movies.managedRoot);
  const {targetId}=f.repo.movies.request(f.user.id,fixtureMovie,defaultVideoQualityPolicy);
  const phase=failure==="scan" ? "scan_request" : "verify_catalog";
  const before=phaseCount("movie",phase);
  let calls=0;
  services.library[failure]=async()=>{calls++;throw Error("Plex unavailable");};
  using ports=videoProviders({movie:services});
  using clock=videoClock(f.db);
  addOffer("unavailable",1920);
  queueMovieAcquisition(forMovieAdmission(f.repo),targetId,"initial");
  const tick=operationDispatcher({...f.context,movieServices:services});
  for (let n=0;n<16&&!calls;n++){
    clock.advance(f.db);
    await tick().catch(error=>expect(String(error)).toContain("Plex unavailable"));
  }
  expect(calls).toBe(1);
  expect(phaseCount("movie",phase)).toBe(before+1);
  expect(f.repo.movies.target(targetId)!.active_version_id).toBeNull();
  expect(acquisitionLatencyPrometheus(forStateRead(f.repo))).toContain(
    'podible_acquisition_latency_seconds_count{media="movie",phase="queued_to_ready"} 0\n');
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
  movie.addOffer("film",1920);
  tv.addPack("episodes",keys);
  using ports=videoProviders({movie:movie.services,tv:tv.services,entry:()=>f.repo.tv.entries()[0]!});
  queueMovieAcquisition(forMovieAdmission(f.repo),film.targetId,"initial");
  f.repo.jobs.admit({ kind: "tv", requestId: season.requestId, reason: "initial", seasons: true });
  const metric=(media:string,stat:string,phase="complete_to_ready")=>{
    const prefix='podible_acquisition_latency_seconds_'+stat+'{media="'+media+'",phase="'+phase+'"} ';
    return Number(acquisitionLatencyPrometheus(forStateRead(f.repo)).split("\n").find(line=>line.startsWith(prefix))?.slice(prefix.length));
  };
  const phases=["lock_wait","scan_request","verify_catalog"];
  const before=new Map<string,number>();
  const samples=new Map<string,number>();
  for(const [media,services] of [["movie",movie.services],["tv",tv.services]] as const){
    for (const phase of phases) before.set(media+phase,phaseCount(media,phase));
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
    // Keep the wall clock running while Plex verifies the batch.
    f.repo.operations.signalTransfers();
    await tick();
  }
  await f.reopen();
  expect(f.repo.movies.target(film.targetId)?.active_version_id).toBeTruthy();
  expect(f.repo.tv.activeEpisodes(season.targetId)).toHaveLength(3);
  const report=Bun.spawnSync([process.execPath,"run",join(import.meta.dir,"../../scripts/report-plex-latency.ts"),
    "--db",join(f.root,"app.sqlite")]);
  expect(report.stderr.toString()).toBe("");
  expect(report.exitCode).toBe(0);
  const timing=JSON.parse(report.stdout.toString()).report;
  for(const [media,goal] of [["movie",12],["tv",20]] as const){
    expect(metric(media,"count")).toBe(1);
    const members=media==="movie" ? 1 : keys.length;
    expect(metric(media,"count","view_reconcile")).toBe(members);
    expect(metric(media,"sum","view_reconcile")).toBeGreaterThan(0);
    for (const phase of phases) expect(phaseCount(media,phase)-before.get(media+phase)!).toBe(members);
    const elapsed=metric(media,"sum");
    const rows=timing.find((row:{media:string})=>row.media===media).samples;
    expect(rows).toHaveLength(1);
    expect(rows[0].totalMs/1000).toBeCloseTo(elapsed,3);
    expect(elapsed).toBeCloseTo(metric(media,"sum","complete_to_publish")+metric(media,"sum","publish_to_ready"),3);
    expect(metric(media,"sum","publish_to_ready")).toBeGreaterThanOrEqual(0.035);
    expect(elapsed).toBeLessThan(goal);
    console.info(`Local ${media}: ${elapsed}s from completion to verified, goal ${goal}s (simulated Plex)`);
  }
});
