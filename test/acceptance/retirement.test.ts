import { expect,test } from "bun:test";
import { readFile } from "node:fs/promises";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { WorkerContext } from "../../src/worker/context";
import { readRetirementEvidence } from "../../src/media/torrent-retirement-evidence";
import { retirementFixture } from "../fixtures/torrent-retirement";
import { packFixture } from "../fixtures/pack-retirement";
import { publishSharedVersion } from "../fixtures/shared-version";

function maintenance(repo:WorkerContext["repo"],adapters:WorkerContext["stewardshipAdapters"]) {
  return async (job=repo.createJob({type:"torrent_stewardship_collect",maxAttempts:1}))=>{
    await operationDispatcher({repo,getSettings:()=>repo.getSettings(),stewardshipAdapters:adapters})();
    expect(repo.getJob(job.id)?.status).toBe("succeeded");
  };
}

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
    expect(readRetirementEvidence(f.repo,f.binding.key)?.samples).toHaveLength(3);
    expect(f.service.pending()).toHaveLength(1);
    const reads = f.readCount();
    await run();
    expect(f.readCount()).toBeGreaterThan(reads);
    expect(f.service.pending()).toHaveLength(0);
    expect(f.removeCount()).toBe(1);
    expect(await readFile(f.retainedFile,"utf8")).toBe("seed data must survive");
  } finally { await f.close(); }
});
