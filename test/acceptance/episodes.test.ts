import { videoClock, videoProviders } from "../fixtures/video-providers";
import {
  forEnsurePresentIntent, forRecoveryService, forRequestTvSelection, forScreenWithdrawal,
} from "../fixtures/inputs";
import { expect, test, setSystemTime } from "bun:test";
import { join } from "node:path";
import { requestTvSelection, withdrawTvRequest } from "../../src/tv/service";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { tvRoots, tvViewEntries } from "../../src/tv/publication";
import { realpath, unlink } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { RecoveryService } from "../../src/media/recovery";
import { ensurePresentIntent } from "../../src/media/retention-service";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { fixture } from "../fixtures/pressure";
import { fixtureTvCatalog, fixtureTvEntry } from "../fixtures/tv-catalog";
import { catalog, fixtureServices } from "../fixtures/tv-services";

test("the first feed after an air date fills only the requested aired episode after restart",async()=>{
  await using f = await fixture();
  const root = join(f.root,"tv");
  f.settings.tv.managedRoot=root;
  f.settings.tv.plexViewPath="/fixture/tv";
  f.repo.settings.updateSettings(f.settings);
  const tv=fixtureServices(root,undefined,fixtureTvEntry());
  using ports = videoProviders({tv:tv.services,entry:()=>f.repo.tv.entries()[0]!});
  const {catalog}=fixtureTvCatalog();
  try {
    setSystemTime(new Date("2098-12-31T23:00:00Z"));
    const request=await requestTvSelection(forRequestTvSelection(f.repo),catalog,f.user.id,{tmdbId:70,seasonNumbers:[2]});
    expect(f.repo.tv.acquisitions(request.targetId)).toHaveLength(0);
    expect(f.repo.tv.requestedEpisodes(request.requestId).map(e=>e.key)).toEqual(["tvdb:7004"]);
    await f.reopen();
    setSystemTime(new Date("2099-01-01T01:00:00Z"));
    const pack=tv.addPack("premiere",["tvdb:7004","tvdb:7002","tvdb:7003","tvdb:7000"]);
    const incoming={mediaType:"tv" as const,provider:pack.provider,guid:"after-air",
      title:"A Work S02E01 WEB",url:pack.url,infoHash:pack.infoHash,sizeBytes:pack.sizeBytes,
      seeders:4,leechers:null,raw:{}};
    Object.assign(pack,releaseOfferFromResult(incoming));
    const now=new Date().toISOString();
    f.repo.releaseInbox.ensureFeed("feed",pack.provider,"tv",now);
    const releaseIds=f.repo.releaseInbox.ingest("feed",[incoming],now);
    const job=f.repo.jobs.schedule({type:"tv_feed_match",payload:{releaseIds}});
    const tick=operationDispatcher({...f.context,tvServices:tv.services});
    for(let i=0;i<24&&!f.repo.tv.activeEpisodes(request.targetId).length;i++){
      f.db.run("UPDATE operations SET due_ms=0 WHERE status='ready'");
      await tick();
    }
    expect(f.repo.jobs.getJobStatus(job.id),f.repo.jobs.getJob(job.id)?.error??"").toBe("succeeded");
    expect(tv.sourceAdds).toBe(1);
    expect(tv.stats.searches).toBe(0);
    expect(f.repo.tv.activeEpisodes(request.targetId).map(e=>e.episode_id)).toEqual(request.episodeIds);
    expect(f.repo.tv.requests()).toHaveLength(1);
  } finally {setSystemTime();}
});

test("overlap during the first add fills gaps once and keeps the shared double episode",async()=>{
  await using f = await fixture();
  const root = join(f.root,"tv");
  f.settings.tv.managedRoot=root;
  f.settings.tv.plexViewPath="/fixture/tv";
  f.repo.settings.updateSettings(f.settings);
  const tv=fixtureServices(root);
  using ports = videoProviders({tv:tv.services,entry:()=>f.repo.tv.entries()[0]!});
  using clock = videoClock(f.db);
  const entry=catalog();
  entry.episodes[3]!.airDate="2019-01-01";
  const keys=entry.episodes.map(ep=>ep.key);
  const bob=f.repo.identity.upsertUser({provider:"local",providerUserId:"bob",username:"bob",isAdmin:false});
  function request(viewer:number,episodes:string[]) {
    const result=f.repo.tv.request(viewer,entry,defaultVideoQualityPolicy,episodes);
    ensurePresentIntent(forEnsurePresentIntent(f.repo),{namespace:"tv-target",id:String(result.targetId)},"Viewer requested episodes");
    f.repo.jobs.admit({ kind: "tv", requestId: result.requestId, reason: "initial", seasons: true });
    return result;
  }
  const alice=request(f.user.id,keys.slice(0,3));
  const releases=[tv.addRelease("double",keys.slice(0,2)),tv.addRelease("third",[keys[2]!]),tv.addRelease("fourth",[keys[3]!])];
  const added:string[]=[];
  const add=tv.services.client.ensureAdded;
  let second:ReturnType<typeof request>|undefined;
  tv.services.client.ensureAdded=async input=>{
    const ref=await add(input);
    added.push(ref.nativeId);
    second??=request(bob.id,keys.slice(1));
    return ref;
  };
  const active=()=>f.repo.tv.activeEpisodes(alice.targetId);
  const run=async (count:number)=>{
    const tick=operationDispatcher({...f.context,tvServices:tv.services});
    for(let i=0;i<32&&active().length<count;i++){
      clock.advance(f.db);
      f.db.run("UPDATE operations SET due_ms=0 WHERE status='ready'");
      await tick();
    }
    expect(active().length).toBeGreaterThanOrEqual(count);
  };
  await run(2);
  // A single turn may publish the third episode alongside the double.
  const first=active().map(ep=>ep.episode_id).sort();
  expect(first).toEqual(alice.episodeIds.slice(0,first.length));
  expect(f.repo.tv.missingEpisodes(alice.requestId).map(ep=>ep.key)).toEqual(keys.slice(first.length,3));
  await f.reopen();
  await run(4);
  expect(active()).toHaveLength(4);
  expect(added.sort()).toEqual(releases.map(r=>r.infoHash!).sort());
  expect(f.repo.tv.missingEpisodes(second!.requestId)).toEqual([]);
  withdrawTvRequest(forScreenWithdrawal(f.repo),alice.requestId);
  const roots=tvRoots(root,f.settings.tv.plexViewPath);
  const files=tvViewEntries(f.repo.tv,roots);
  expect(files).toHaveLength(3);
  const double=files.find(file=>file.relativePath.includes("E01-E02"))!;
  expect(await realpath(join(roots.viewRoot,double.relativePath))).toBe(double.contentPath);
  expect(f.repo.tv.missingEpisodes(second!.requestId)).toEqual([]);
  expect(tv.stats.removals).toBe(0);

  await unlink(double.contentPath);
  const key={namespace:"tv-target" as const,id:String(alice.targetId)};
  const repair=new RecoveryService(forRecoveryService(f.repo));
  const before=repair.preview({targets:[key]}).resources[0]!;
  expect(before.action,JSON.stringify(before.reasons)).toBe("queue-acquisition");
  const recovered=repair.recover({operationId:randomUUID(),targets:[{key,expectedRevision:before.revision,action:"queue-acquisition"}]});
  expect(recovered.results[0]!.status).toBe("queued");
  expect(active().map(ep=>ep.episode_id).sort()).toEqual(second!.episodeIds.slice(1));
  expect(f.repo.tv.missingEpisodes(second!.requestId).map(ep=>ep.key)).toEqual([keys[1]!]);
});
