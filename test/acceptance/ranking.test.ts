import { expect,test } from "bun:test";
import { clientId,fixture,addEdition } from "../fixtures/pressure";
import { fixture as addSeason } from "../fixtures/whole-season";
import { observeTransfers } from "../../src/worker/metrics-operation";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { stat } from "node:fs/promises";

test("one collector protects a scarce season and a book before an abundant movie", async()=>{
  await using f = await fixture();
  const book = await addEdition(f);
  await using season = await addSeason({},f);
  season.adapters.observeDisk = f.adapters.observeDisk;
  const movie = await f.add(1);
  const now = Date.now();
  expect(await observeTransfers({db: f.repo.db,transferMetricsAdapters:{now:()=>now,connection:{clientId,async get(ids){
    return {torrents:ids.map(id=>({...f.torrents.get(id),totalSize:5000,haveValid:5000,haveUnchecked:0,
      trackerStats:[{lastScrapeTime:Math.floor(now/1000),lastScrapeSucceeded:true,seederCount:40,leecherCount:1}]}))};
  }}}})).toBe(true);
  const key = "movie:"+movie.requested.targetId;
  expect(f.repo.transferMetrics.pressureEvidence(now).copies.get(key)).toBe(39);
  expect(f.repo.transferMetrics.pressureEvidence(now+181000).copies.get(key)).toBe(0);
  expect((await season.service().audit(season.scope)).eligible).toBe(true);
  const job = f.repo.jobs.createJob({type:"retention_cleanup",maxAttempts:1});
  await operationDispatcher({...f.context,retentionAdapters:f.adapters,tvRetentionAdapters:season.adapters})();
  expect(f.repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  expect(await Bun.file(movie.canonical).exists()).toBe(false);
  expect(await Bun.file(book.file).exists()).toBe(true);
  expect(await Bun.file(season.files[0]!.canonical).exists()).toBe(true);
  expect(f.repo.movies.requestById(movie.requested.requestId)?.withdrawn_at).toBeNull();
});

test("a waiting swarm favors a larger removal only if it can finish above reserve", async()=>{
  for (const fit of [true,false]) {
    await using f = await fixture();
    const older = await f.add(1,1,200);
    const larger = await f.add(2,1,180,2);
    const pending = await f.add(3,2);
    const bytes = (await stat(older.canonical)).blocks*512;
    f.setAvailable(f.settings.retention.minimumFreeBytes-1);
    const now = Date.now();
    expect(await observeTransfers({db: f.repo.db,transferMetricsAdapters:{connection:{clientId,async get(){
      return {torrents:[{...f.torrents.get(pending.hash),status:4,totalSize:bytes*2+(fit?-1:0),haveValid:0,haveUnchecked:0,
        trackerStats:[{lastScrapeTime:Math.floor(now/1000),lastScrapeSucceeded:true,seederCount:1,leecherCount:12}]}]};
    }}}})).toBe(true);
    expect(f.repo.transferMetrics.pressureEvidence().downloads[0]?.waiting).toBe(11);
    const job = f.repo.jobs.createJob({type:"retention_cleanup",maxAttempts:1});
    await operationDispatcher({...f.context,retentionAdapters:f.adapters})();
    expect(f.repo.jobs.getJob(job.id)?.status).toBe("succeeded");
    expect(await Bun.file(older.canonical).exists()).toBe(fit);
    expect(await Bun.file(larger.canonical).exists()).toBe(!fit);
  }
});
