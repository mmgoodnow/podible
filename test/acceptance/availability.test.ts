import { expect, test } from "bun:test";
import { join } from "node:path";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { queueMovieAcquisition } from "../../src/movies/service";
import { queueTvSeasons } from "../../src/tv/acquisition";
import { acquisitionLatencyPrometheus } from "../../src/media/acquisition-latency";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/pressure";
import { createFixtureMovieServices,fixtureMovie } from "../fixtures/movie-services";
import { catalog,fixtureServices } from "../fixtures/tv-services";

test("movie and episode batch latency include Plex verification and survive restart",async()=>{
  await using f = await fixture();
  const root=join(f.root,"tv");
  f.settings.tv.managedRoot=root;
  f.settings.tv.plexViewPath="/fixture/tv";
  f.repo.updateSettings(f.settings);
  const movie=createFixtureMovieServices(f.settings.movies.managedRoot);
  const tv=fixtureServices(root);
  const show=catalog(),keys=show.episodes.slice(0,3).map(e=>e.key);
  const film=f.repo.movies.request(f.user.id,fixtureMovie,defaultVideoQualityPolicy);
  const season=f.repo.tv.request(f.user.id,show,defaultVideoQualityPolicy,keys);
  const hashes=[movie.addOffer("film",1920),tv.addPack("episodes",keys)].map(o=>o.infoHash!);
  queueMovieAcquisition(f.repo,film.targetId,"initial");
  queueTvSeasons(f.repo,season.requestId);
  const metric=(media:string,stat:string,phase="complete_to_ready")=>{
    const prefix='podible_acquisition_latency_seconds_'+stat+'{media="'+media+'",phase="'+phase+'"} ';
    return Number(acquisitionLatencyPrometheus(f.repo).split("\n").find(line=>line.startsWith(prefix))?.slice(prefix.length));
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
