import { videoClock, videoProviders } from "../fixtures/video-providers";
import { forMovieAdmission, forStateRead } from "../fixtures/inputs";
import { expect,setSystemTime,test } from "bun:test";
import { requestGrace } from "@podible/engine/retention";
import { readFile, rename, writeFile } from "node:fs/promises";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { WorkerHost } from "../fixtures/native-worker";
import type { TestStores } from "../fixtures/stores";
import { readRetirementEvidence } from "../../src/media/torrent-retirement-evidence";
import { retirementFixture } from "../fixtures/torrent-retirement";
import { packFixture } from "../fixtures/pack-retirement";
import { publishSharedVersion } from "../fixtures/shared-version";
import { clientId, fixture } from "../fixtures/pressure";
import { interruptVerifiedPublication, testBookJourney } from "../fixtures/journeys";
import { maintenanceJourney } from "../fixtures/journey-retirement";
import { MINIMUM_SEED_SECONDS } from "../../src/media/torrent-stewardship-types";
import { fixtureMovie,createFixtureMovieServices } from "../fixtures/movie-services";
import { queueMovieAcquisition } from "../../src/movies/service";

function maintenance(repo:TestStores,adapters:WorkerHost["stewardshipAdapters"]) {
  return async (job: { id: number } = repo.jobs.schedule({type:"torrent_stewardship_collect",maxAttempts:1}))=>{
    const tick=operationDispatcher({db: repo.db,getSettings:()=>repo.settings.ensureSettings(),stewardshipAdapters:adapters});
    for(let i=0;i<5 && repo.jobs.getJobStatus(job.id)==="queued";i++) await tick();
    expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  };
}

test("a finished test drops demand before seed time and a real request adopts its copy",async()=>{
  await using f=await fixture();
  const {services,stats,addOffer}=createFixtureMovieServices(f.settings.movies.managedRoot);
  using ports = videoProviders({movie:services});
  using clock = videoClock(f.db);
  addOffer("temporary",1920);
  const request=()=>f.repo.movies.request(f.user.id,fixtureMovie,f.settings.movies.qualityPolicy);
  const first=f.repo.jobs.transaction(()=>{
    const item=request();
    f.repo.testRequests.mark("movie",item.targetId,item.requestId,f.user.id);
    queueMovieAcquisition(forMovieAdmission(f.repo),item.targetId,"initial");
    return item;
  });
  const tick=operationDispatcher({...f.context,movieServices:services});
  const active=()=>f.repo.movies.target(first.targetId)?.active_version_id;
  for(let i=0;i<20&&!active();i++){
    clock.advance();
    await tick();
  }
  const version=active();
  expect(version).toBeTruthy();
  const sweep=()=>maintenance(f.repo,{connection:null,retirement:{daemon:null}})();
  await sweep();
  expect(f.repo.movies.requestById(first.requestId)?.withdrawn_at).toBeTruthy();
  expect(f.repo.testRequests.get("movie",first.targetId)?.phase).toBe("released");
  expect(active()).toBe(version);
  await f.reopen();
  const real=request();
  expect(real.targetId).toBe(first.targetId);
  await sweep();
  expect(f.repo.testRequests.pending()).toEqual([]);
  expect(f.repo.movies.requestById(real.requestId)?.withdrawn_at).toBeNull();
  expect(active()).toBe(version);
  expect(stats.snatches).toBe(1);
  expect(stats.removals).toBe(0);
});

test("abandoning a test book releases the claim but cleanup waits for actual seeding",async()=>{
  const f=await retirementFixture({testBook:true,frozenSeedSeconds:1});
  try {
    const test=f.repo.testRequests.pending()[0]!;
    expect(f.repo.catalog.withdrawRequest(test.itemId,test.userId)).toBe(true);
    const sweep=maintenance(f.repo,{connection:null,retirement:f.adapters});
    f.setNow(Date.now()+40*86400_000);
    await sweep(f.job);
    expect(f.repo.testRequests.pending()[0]?.phase).toBe("released");
    expect(f.repo.catalog.getBookRow(test.itemId)).not.toBeNull();
    expect(f.removeCount()).toBe(0);
    f.record()!.secondsSeeding=30*86400;
    f.record()!.error=0;
    const tracker=(f.record()!.trackerStats as Record<string,unknown>[])[0]!;
    Object.assign(tracker,{lastAnnounceTime:Math.floor(f.now()/1000),lastAnnounceSucceeded:true,lastAnnounceResult:"Success"});
    await sweep();
    expect(f.repo.catalog.getBookRow(test.itemId)).toBeNull();
    await sweep();
    expect(f.removeCount()).toBe(1);
    expect(await readFile(f.retainedFile,"utf8")).toBe("seed data must survive");
  } finally {await f.close();}
});

for (const adopt of [true,false]) test(adopt
  ? "returning demand adopts a released test book across restart"
  : "changed source files block test book retirement after the seed minimum", async () => {
  await using f = await fixture();
  using interrupted = interruptVerifiedPublication(f);
  const {client,nativeId} = await testBookJourney(f,clientId);
  const {state,pass} = await maintenanceJourney(f,client,nativeId,"books");
  await pass();
  const [receipt] = f.repo.testRequests.pending();
  expect(receipt?.phase).toBe("released");
  await f.reopen();
  const bookId = receipt!.itemId;
  if (adopt) {
    f.repo.catalog.recordRequest(bookId,f.user.id);
    expect(f.repo.testRequests.pending()).toEqual([]);
  } else {
    // Keep the path, daemon, membership and size. Only the inspected file changed.
    const [file] = await client.files({clientId:client.id,nativeId});
    const bytes = await readFile(file!.path);
    await rename(file!.path,file!.path+".old");
    await writeFile(file!.path,Buffer.alloc(bytes.length,42));
  }
  state.seconds = MINIMUM_SEED_SECONDS;
  state.reads.length = 0;
  setSystemTime(Date.now()+requestGrace+5000);
  try { await pass(); await pass(); } finally { setSystemTime(); }
  if (!adopt) {
    expect(state.reads).toContain(MINIMUM_SEED_SECONDS);
    expect(f.repo.testRequests.pending()[0]?.phase).toBe("released");
  }
  expect(state.removed).toEqual([]);
  expect(f.repo.registrations.review({clientId:client.id,infoHash:nativeId}).status).toBe("idle");
  expect(f.repo.catalog.getBookRow(bookId)).not.toBeNull();
  expect(f.repo.assets.editions(bookId).ebook).toBeTruthy();
});

test("maintenance retires only a displaced episode after 30 actual seed days",async()=>{
  const f = await packFixture();
  try {
    const run = maintenance(f.repo,{connection:null,retirement:f.adapters});
    const selected = f.repo.tv.activeEpisodes(f.targetId);
    const days = 30*86400;
    const [first,second] = f.old;
    for (const {record} of [...f.old,f.pack]) {
      record.error = 0;
      record.trackerStats = record.trackerStats.map(t=>({...t,lastAnnounceSucceeded:true,lastAnnounceResult:"Success"}));
    }
    first!.record.secondsSeeding = days-1;
    second!.record.secondsSeeding = days;
    publishSharedVersion(f.db,second!.files[0]!.id);
    await run(f.job);
    await run();
    await run();
    expect(f.removes).toEqual([]);
    expect(f.plexCalls()).toBe(0);
    first!.record.secondsSeeding = days;
    f.plex(false);
    await run();
    expect(f.plexCalls()).toBeGreaterThan(0);
    expect(f.removes).toEqual([]);
    f.plex(true);
    for (let turn=0;turn<3;turn++) await run();
    expect(f.removes).toEqual([{ids:[first!.record.id],"delete-local-data":false}]);
    expect(f.records.has(second!.ref.nativeId)).toBe(true);
    expect(f.records.has(f.pack.ref.nativeId)).toBe(true);
    expect(f.repo.tv.activeEpisodes(f.targetId)).toEqual(selected);
    await f.unchanged();
  } finally { await f.close(); }
});

test("maintenance reconciles lost orphan removal after independent tracker observations",async()=>{
  const f = await retirementFixture({freshEvidence:true});
  try {
    const run = maintenance(f.repo,{connection:f.connection,now:f.now,retirement:f.adapters});
    const row = f.record()!;
    const trackers = row.trackerStats as object[];
    f.loseAck();
    for (let i=0;i<5;i++) {
      f.setNow(f.now()+900000);
      row.secondsSeeding+=900;
      row.labels=i===1?[]:["Podible Books"];
      row.trackerStats=trackers.map(t=>({...t,lastAnnounceTime:f.now()/1000,lastAnnounceTimedOut:i===0}));
      await run(i===0?f.job:undefined);
      expect(f.removeCount()).toBe(i===4?1:0);
      if (i<4) await run(); // Alternating screen inventory page
    }
    expect(readRetirementEvidence(forStateRead(f.repo),f.binding.key)?.samples).toHaveLength(3);
    expect(f.service.pending()).toHaveLength(1);
    const reads = f.readCount();
    await run();
    expect(f.readCount()).toBeGreaterThan(reads);
    expect(f.service.pending()).toHaveLength(0);
    expect(f.removeCount()).toBe(1);
    expect(await readFile(f.retainedFile,"utf8")).toBe("seed data must survive");
  } finally { await f.close(); }
});
