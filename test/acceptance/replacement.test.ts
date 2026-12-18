import { expect, test } from "bun:test";
import { queueMovieAcquisition } from "../../src/movies/service";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";

test("a choice changed during metadata retrieval cannot start the previously reviewed download",async()=>{
  const s=await movieLibrary();
  try {
    const {repo,fixture}=s;
    fixture.addOffer("reviewed",1920);
    const next=fixture.addOffer("manual",1280);
    const row=s.enqueue();
    const fetch=fixture.services.fetchMetainfo;
    fixture.services.fetchMetainfo=async (...args)=>{
      const result=await fetch(...args);
      repo.movies.decision(row.id,{manualOffer:next});
      return result;
    };
    await expect(operationDispatcher(s.context)()).rejects.toThrow("selection changed");
    expect(fixture.stats.snatches).toBe(0);
    expect(JSON.parse(repo.movies.acquisition(row.id)!.decision_json!).manualOffer.key).toBe(next.key);
  } finally {await s.close();}
});

test("concurrent upgrades join one publication and a manual choice cannot displace its winner",async()=>{
  const s=await movieLibrary();
  try {
    const {repo,fixture,request:{targetId}}=s;
    const tick=operationDispatcher(s.context);
    const first=fixture.addOffer("first",1280);
    s.enqueue();
    await tick();
    repo.operations.signalTransfers("torrent:"+first.infoHash);
    await tick();
    const incumbent=()=>repo.movies.target(targetId)!;
    const previous=incumbent();
    expect(previous.active_version_id).toBeGreaterThan(0);
    const better=fixture.addOffer("better",1920);
    const upgrade=queueMovieAcquisition(repo,targetId,"upgrade").acquisition;
    await tick();
    const tie=fixture.addOffer("tie",1920);
    const verify=fixture.services.library.verify;
    let raced=false;
    fixture.services.library.verify=async (...args)=>{
      raced=true;
      expect(incumbent()).toEqual(previous);
      const joined=queueMovieAcquisition(repo,targetId,"upgrade");
      const manual=queueMovieAcquisition(repo,targetId,"recovery",tie);
      for (const row of [joined,manual]) {
        expect(row.shared).toBe(true);
        expect(row.acquisition.id).toBe(upgrade.id);
      }
      return verify(...args);
    };
    repo.operations.signalTransfers("torrent:"+better.infoHash);
    await tick();
    expect(raced).toBe(true);
    const winner=incumbent();
    expect(winner.active_version_id).toBe(repo.movies.importedVersion(upgrade.id));
    expect(winner.revision).toBe(previous.revision+1);
    expect(repo.movies.downloads(targetId,upgrade.id).map(row=>row.native_id)).toEqual([better.infoHash!]);
    fixture.services.library.verify=verify;
    queueMovieAcquisition(repo,targetId,"upgrade");
    await tick();
    expect(incumbent()).toEqual(winner);
    expect(fixture.stats.snatches).toBe(2);
    expect(()=>repo.movies.stagePublication(targetId,previous.active_version_id!)).toThrow("not an upgrade");
  } finally {await s.close();}
});
