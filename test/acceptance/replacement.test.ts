import { pendingVideo, movieVersionFor } from "../fixtures/video-state";
import { videoClock } from "../fixtures/video-providers";
import { forMovieAdmission, forReportConfirmedReleaseNuke } from "../fixtures/inputs";
import { expect, spyOn, test } from "bun:test";
import { queueMovieAcquisition } from "../../src/movies/service";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";
import { fixtureMovie } from "../fixtures/movie-services";
import { issuesRouter } from "../../src/rpc/issues-router";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { reportConfirmedReleaseNuke } from "../../src/media/release-health";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { journal } from "@podible/lifecycle/engine-journal";
import { restore } from "../../src/runtime/lifecycle-session";

test("diagnosis leaves the reported copy alone; only confirmation permits an equal replacement",async()=>{
  const s=await movieLibrary();
  try {
    using ports = s.providers();
    using clock = videoClock(s.db);
    const {repo,fixture,user,request:{targetId}}=s;
    const admin=repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
    const tick=operationDispatcher({...s.context,assessScreenIssue:async()=>({focus:"playback-unverified"})});
    fixture.addOffer("original",1920);
    s.enqueue();
    await tick();
    clock.advance();
    await tick();
    const selected=()=>repo.movies.target(targetId)!.active_version_id;
    const original=selected();
    const source=repo.movies.downloads(targetId)[0]!;
    const subject={media:"movie" as const,tmdbId:fixtureMovie.tmdbId};
    const copies=()=>repo.screenIssues.listMine(user.id,{title:subject,limit:10}).copies!;
    const copy=copies()[0]!;
    expect(copy.label).toContain("1080p");
    // Playback problems warrant diagnosis. Only a scoped wrong-content report
    // from the requesting viewer can directly authorize a replacement.
    const token=rpcToken(repo,user.id);
    const file=()=>rpcContext(repo,token).execute(issuesRouter.routes.create,
      {subject,copyKey:copy.key,category:"playback",description:"Playback stops before the ending"});
    const report=await file();
    expect(report.repairQueued).toBeUndefined();
    expect(await tick()).toBe(true);
    expect(repo.screenIssues.diagnosisInput(report.id)).toMatchObject({saved:{focus:"playback-unverified"}});
    expect(repo.jobs.latestJobByType("screen_issue_diagnosis")?.status).toBe("succeeded");
    expect(selected()).toBe(original);
    expect(repo.releaseHealth.evidence(source.id)).toBeNull();
    expect(repo.movies.acquisitions(targetId)).toHaveLength(1);
    fixture.addOffer("replacement",1920);
    s.enqueue("upgrade");
    await tick();
    expect(fixture.stats.snatches).toBe(1);
    const command={reportId:randomUUID(),sourceTorrentId:source.id,reason:"Wrong ending confirmed by operator"};
    reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(repo),command,admin.id);
    await tick();
    clock.advance();
    await tick();
    const repaired=selected();
    expect(repaired).toBeGreaterThan(original!);
    expect(fixture.stats.snatches).toBe(2);
    expect(copies()[0]?.key).not.toBe(copy.key);
    await expect(file()).rejects.toThrow("A report cannot be attached");
    expect(repo.screenIssues.inbox({limit:10}).reports[0]?.copy).toEqual(copy);
    expect(reportConfirmedReleaseNuke(forReportConfirmedReleaseNuke(repo),command,admin.id).idempotent).toBe(true);
    expect(selected()).toBe(repaired);
    expect(repo.releaseHealth.activeMovieTargets(source.id)).toEqual([]);
  } finally {await s.close();}
});

test("a choice changed during metadata retrieval cannot start the previously reviewed download",async()=>{
  const s=await movieLibrary();
  try {
    using ports = s.providers();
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

test("a changed manual torrent cannot authorize an alternative on retry",async()=>{
  const s=await movieLibrary();
  try {
    using ports = s.providers();
    const {repo,fixture,request:{targetId}}=s;
    const selected=fixture.addOffer("manual",1280);
    const other=fixture.addOffer("other",1920);
    const row = queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial",selected).acquisition;
    const fetch=fixture.services.fetchMetainfo;
    const fetched:string[]=[];
    fixture.services.fetchMetainfo=async (offer,...args)=>{
      fetched.push(offer.key);
      return fetch(other,...args);
    };
    const owner="movie:"+row.id;
    const operation="acquisition:"+owner;
    expect(await operationDispatcher(s.context)()).toBe(true);
    using db=openDatabase(join(s.root,"app.sqlite"));
    const restarted=testStores(db);
    const saved=restore(owner,journal(db,owner).read());
    expect(saved.state.demands).toMatchObject([{pin:{kind:"release",id:selected.key}}]);
    expect(saved.state.attempts).toMatchObject([{release:selected.key,phase:"rejected",reason:"conflict"}]);
    expect(saved.state.acquisitions).toMatchObject([{phase:"exhausted"}]);
    expect(saved.last?.reasons.some(r=>r.reason==="pin")).toBe(true);
    expect(restarted.movies.events(targetId).at(-1)).toMatchObject({acquisitionId:row.id,stage:"blocked"});
    expect(restarted.operations.get(operation)).toMatchObject({status:"done",failures:0});
    expect(await operationDispatcher({...s.context,db:restarted.db,getSettings:()=>restarted.settings.ensureSettings()})()).toBe(false);
    expect(restarted.movies.target(targetId)?.active_version_id).toBeNull();
    expect(fetched).toEqual([selected.key]);
    expect(fixture.stats.searches).toBe(0);
    expect(fixture.stats.snatches).toBe(0);
    expect(restarted.movies.downloads(targetId)).toEqual([]);
  } finally {await s.close();}
});

test("an accepted manual transfer is reconciled but never started after its selection changes",async()=>{
  const s=await movieLibrary();
  try {
    using ports = s.providers();
    using clock = videoClock(s.db);
    const {repo,fixture,request:{targetId}}=s;
    const selected=fixture.addOffer("manual",1280);
    const other=fixture.addOffer("other",1920);
    const row=queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial",selected).acquisition;
    const client=fixture.services.client;
    const add=client.ensureAdded.bind(client);
    using resume=spyOn(client,"resume");
    using submit=spyOn(client,"ensureAdded").mockImplementation(async input=>{
      const result=await add(input);
      repo.movies.decision(row.id,{manualOffer:{...other,key:selected.key}});
      return result;
    });
    await expect(operationDispatcher(s.context)()).rejects.toThrow("selection changed");
    expect(fixture.stats.snatches).toBe(1);
    clock.advance();
    await expect(operationDispatcher(s.context)()).rejects.toThrow("Acquisition unresolved: stale");
    expect(repo.movies.downloads(targetId,row.id).map(d=>d.native_id)).toEqual([selected.infoHash!]);
    expect(fixture.stats.searches).toBe(0);
    expect(submit).toHaveBeenCalledTimes(1);
    expect(resume).not.toHaveBeenCalled();
    expect(repo.movies.target(targetId)?.active_version_id).toBeNull();
  } finally {await s.close();}
});

test("concurrent upgrades join one publication and a manual choice cannot displace its winner",async()=>{
  const s=await movieLibrary();
  try {
    using ports = s.providers();
    using clock = videoClock(s.db);
    const {repo,fixture,request:{targetId}}=s;
    const tick=operationDispatcher(s.context);
    fixture.addOffer("first",1280);
    s.enqueue();
    await tick();
    clock.advance();
    await tick();
    const incumbent=()=>repo.movies.target(targetId)!;
    const previous=incumbent();
    expect(previous.active_version_id).toBeGreaterThan(0);
    const better=fixture.addOffer("better",1920);
    const upgrade=queueMovieAcquisition(forMovieAdmission(repo),targetId,"upgrade").acquisition;
    await tick();
    const tie=fixture.addOffer("tie",1920);
    const verify=fixture.services.library.verify;
    let raced=false;
    fixture.services.library.verify=async (...args)=>{
      raced=true;
      expect(incumbent()).toEqual(previous);
      const joined=queueMovieAcquisition(forMovieAdmission(repo),targetId,"upgrade");
      const manual=queueMovieAcquisition(forMovieAdmission(repo),targetId,"recovery",tie);
      for (const row of [joined,manual]) {
        expect(row.shared).toBe(true);
        expect(row.acquisition.id).toBe(upgrade.id);
      }
      return verify(...args);
    };
    clock.advance();
    await tick();
    expect(raced).toBe(true);
    const winner=incumbent();
    expect(winner.active_version_id).toBe(movieVersionFor(repo.movies, upgrade.id));
    expect(winner.revision).toBe(previous.revision+1);
    expect(repo.movies.downloads(targetId,upgrade.id).map(row=>row.native_id)).toEqual([better.infoHash!]);
    fixture.services.library.verify=verify;
    queueMovieAcquisition(forMovieAdmission(repo),targetId,"upgrade");
    await tick();
    expect(incumbent()).toEqual(winner);
    expect(fixture.stats.snatches).toBe(2);
    // A fresh search with only a downgrade must leave the winner in place.
    fixture.clearOffers();
    fixture.addOffer("lower",1280);
    const searches = fixture.stats.searches;
    queueMovieAcquisition(forMovieAdmission(repo),targetId,"upgrade");
    clock.advance();
    await tick();
    expect(fixture.stats.searches).toBe(searches+1);
    expect(fixture.stats.snatches).toBe(2);
    expect(incumbent()).toEqual(winner);
    expect(pendingVideo(repo.movies)).toEqual([]);
  } finally {await s.close();}
});
