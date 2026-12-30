import { realpathSync } from "node:fs";
import { join } from "node:path";
import { tvRoots, tvViewEntries } from "../../src/tv/publication";
import { expect, spyOn, test } from "bun:test";
import * as engine from "@podible/engine/step";
import * as plex from "@podible/tv/plex";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { createPodibleFetchHandler } from "../../src/http";
import { openDatabase } from "../../src/db";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { screenIssuePageSchema, screenIssueSchema, type CreateScreenIssue } from "../../src/issues/contracts";
import { fixture, configureDelivery, drainDeliveries, pendingDeliveries } from "../fixtures/notifications";
import { fixtureMovie } from "../fixtures/movie-services";
import { rpcToken } from "../fixtures/rpc";
import { testStores } from "../fixtures/stores";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { videoClock, videoProviders } from "../fixtures/video-providers";

type App = Awaited<ReturnType<typeof fixture>>;
function issues(f: App, userId: number) {
  const token = rpcToken(f.repo,userId);
  const serve = createPodibleFetchHandler(f.db,Date.now());
  const rpc = async (method: string, params: unknown) => {
    const response = await serve(new Request("http://localhost/rpc", {
      method: "POST", headers: {authorization:"Bearer "+token,"content-type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method:"issues."+method,params}),
    }));
    return response.json() as Promise<{result?:unknown; error?:{code:number; message:string}}>;
  };
  return {
    list: async (title: CreateScreenIssue["subject"]) => screenIssuePageSchema.parse((await rpc("listMine",{title})).result),
    file: (subject: CreateScreenIssue["subject"], copyKey?: string) =>
      rpc("create",{subject,copyKey,category:"wrong-content",description:"This plays the wrong title."}),
  };
}

for (const mode of ["movie","tv","double episode"] as const) test(mode + ": a viewer report replaces only the wrong copy after verification and restart", async () => {
  const media = mode === "movie" ? mode : "tv";
  const entry = fixtureTvEntry();
  entry.episodes[2]!.airDate="2020-01-02";
  if (mode==="double episode") entry.episodes[3]!.airDate="2020-01-03";
  for (const episode of entry.episodes.slice(1,mode==="double episode" ? 4 : 3)) {
    episode.identity={stability:"provider",source:"verified-catalog"};
    episode.refs=[{provider:"tvdb",id:episode.key.split(":")[1]!,source:"verified-catalog"}];
  }
  const f = await fixture(entry);
  const {db,repo,film,tv}=f;
  try {
    const viewer=f.user("viewer");
    configureDelivery(repo,[viewer]);
    const api=issues(f,viewer.id);
    let subject:CreateScreenIssue["subject"];
    let sibling:CreateScreenIssue["subject"] | undefined;
    const movieOffer = media==="movie" ? film.addOffer("original",1920) : undefined;
    if (media==="movie") {
      const request=repo.movies.request(viewer.id, fixtureMovie,policy);
      repo.jobs.admit({kind:"movie",targetId:request.targetId,reason:"initial"});
      subject={media,tmdbId:fixtureMovie.tmdbId};
    } else {
      const keys=["tvdb:7001","tvdb:7002"];
      const request=repo.tv.request(viewer.id,entry,policy,keys);
      if (mode==="double episode") tv.addRelease("combined",keys);
      else tv.addPack("original",keys);
      repo.jobs.admit({kind:"tv",requestId:request.requestId,reason:"initial",episodes:request.episodeIds});
      subject={media,entryId:request.entryId,episodeId:request.episodeIds[0]!};
      sibling={...subject,episodeId:request.episodeIds[1]!};
    }
    const ports = media==="movie" ? film : tv;
    await f.run();
    await drainDeliveries(repo,2);
    const roots = tvRoots(f.root,"/plex/tv");
    const combined = mode === "double episode" ? tvViewEntries(repo.tv,roots)[0]! : undefined;
    const original = (await api.list(subject)).copies![0]!;
    const other = sibling && (await api.list(sibling)).copies![0]!;
    if (sibling) {
      expect(other!.key).not.toEqual(original.key);
      expect((await api.file(sibling,original.key)).error?.code).toBe(-32000);
    }
    if (media==="movie") film.addOffer("replacement",1920);
    else tv.addRelease("replacement",["tvdb:7001"]);
    // Stop only the defect decision, after admission. The report, reservation
    // and operation must all roll back, leaving the verified copy intact.
    {
      const reduce=engine.step;
      let stopped=false;
      using barrier=spyOn(engine,"step").mockImplementation((state,input)=>{
        if (input.event.kind!=="defect") return reduce(state,input);
        stopped=true;
        throw Error("Defect decision interrupted");
      });
      expect((await api.file(subject,original.key)).error).toBeDefined();
      expect(stopped).toBe(true);
      expect(await api.list(subject)).toMatchObject({reports:[],copies:[original]});
      expect(db.query("SELECT reason FROM lifecycle_acquisitions").values()).toEqual([["initial"]]);
      expect(db.query("SELECT status FROM operations").values()).toEqual([["done"]]);
      expect(db.query("SELECT id FROM lifecycle_engine_events WHERE target LIKE 'defect:%'").values()).toEqual([]);
    }
    const report=await api.file(subject,original.key);
    expect(report.error).toBeUndefined();
    expect(screenIssueSchema.parse(report.result)).toMatchObject({repairQueued:true,copy:original});
    expect((await api.list(subject)).reports[0]?.repairQueued).toBe(true);
    expect(screenIssueSchema.parse((await api.file(subject,original.key)).result).repairQueued).toBe(true);
    expect(db.query("SELECT kind FROM operations WHERE kind<>'acquisition'").values()).toEqual([]);
    expect(db.query("SELECT reason FROM lifecycle_acquisitions ORDER BY rowid").values()).toEqual([["initial"],["recovery"]]);
    expect(db.query("SELECT id FROM lifecycle_reported_defects").values()).toHaveLength(1);
    expect(db.run("DELETE FROM lifecycle_engine_events WHERE target LIKE 'defect:%'").changes).toBe(1);
    let checking=false;
    const verifiedPaths: string[] = [];
    if (combined) tv.services.library.verify=async (_,files)=>{
      verifiedPaths.push(files[0]!.serverPath);
      if (checking) return true;
      checking=true;
      return false;
    };
    else ports.services.library.verify=async()=>{checking=true;return false;};
    await f.run(()=>checking);
    expect((await api.list(subject)).copies).toEqual([original]);
    if (sibling) expect((await api.list(sibling)).copies).toEqual([other!]);
    expect(ports.stats.snatches).toBe(2);
    const reopened=openDatabase(f.database);
    try {
      const fresh=testStores(reopened);
      // A naming change on restart must not move a link already sent to Plex.
      const render = plex.tvLink;
      using naming = combined ? spyOn(plex,"tvLink").mockImplementation((...args)=>"new/"+render(...args)) : undefined;
      if (!combined) ports.services.library.verify=async()=>true;
      using providers=videoProviders({movie:film.services,tv:tv.services,entry:()=>fresh.tv.entries()[0]!});
      using clock=videoClock(reopened);
      const tick=operationDispatcher({db:reopened,getSettings:()=>fresh.settings.ensureSettings(),
        movieServices:film.services,tvServices:tv.services,downloadNetworkAvailable:async()=>true});
      for (let i=0;i<8;i++) {
        clock.advance();
        if (!await tick()) break;
      }
    } finally { reopened.close(); }
    const replacement=(await api.list(subject)).copies!;
    expect(replacement).toHaveLength(1);
    expect(replacement[0]!.key).not.toBe(original.key);
    if (sibling) expect((await api.list(sibling)).copies).toEqual([other!]);
    expect((await api.file(subject,original.key)).error?.code).toBe(-32000);
    if (movieOffer) {
      // The same source can reappear in RSS after repair, even when its
      // original report is gone from the journal.
      const now=new Date().toISOString();
      repo.releaseInbox.ensureFeed("after-repair",movieOffer.provider,"movie",now);
      const releaseIds=repo.releaseInbox.ingest("after-repair",[{
        ...movieOffer,mediaType:"movie",guid:movieOffer.key,leechers:0,raw:movieOffer.attributes,
      }],now);
      const feed=repo.jobs.schedule({type:"movie_feed_match",payload:{releaseIds}});
      await f.run();
      expect(db.query(`SELECT DISTINCT state->>'$.defects[0].source.identity' FROM lifecycle_engine_events
        WHERE source_job_id=? AND event->>'$.kind'='batch'`).values(feed.id)).toEqual([[movieOffer.infoHash!]]);
      expect((await api.list(subject)).copies).toEqual(replacement);
    }
    expect(ports.stats.snatches).toBe(2);
    expect(pendingDeliveries(db)).toEqual([]);
    if (combined) {
      expect(verifiedPaths.length).toBeGreaterThan(1);
      expect(new Set(verifiedPaths).size).toBe(1);
      // Only a new publication uses the corrected catalog name.
      entry.title = "Corrected Series Title";
      const keys = ["tvdb:7003"];
      const next = repo.tv.request(viewer.id,entry,policy,keys);
      tv.addRelease("third",keys);
      repo.jobs.admit({kind:"tv",requestId:next.requestId,reason:"initial",episodes:next.episodeIds});
      await f.run();
      const view = tvViewEntries(repo.tv,roots);
      expect(view).toHaveLength(3);
      const repaired = view.find(e => e.itemIds.includes(combined.itemIds[0]!))!;
      expect(join(roots.serverViewRoot,repaired.relativePath)).toBe(verifiedPaths[0]!);
      expect(realpathSync(join(roots.viewRoot,repaired.relativePath))).toBe(repaired.contentPath);
      const third = repo.tv.entry(next.entryId)!.episodes.find(e => e.key===keys[0])!;
      expect(view.find(e => e.itemIds.includes("tv:"+next.targetId+":"+third.id))?.relativePath).toContain(entry.title);
      expect(view.find(e => e.relativePath === combined.relativePath)?.itemIds).toEqual([combined.itemIds![1]!]);
      expect(realpathSync(join(roots.viewRoot,combined.relativePath))).toBe(combined.contentPath);
      expect((await api.list(sibling!)).copies).toEqual([other!]);
    }
  } finally { await f.close(); }
},30000);

test("unscoped and unowned reports cannot authorize video replacement", async () => {
  const f=await fixture();
  try {
    const viewer=f.user("viewer");
    const other=f.user("other");
    const request=f.repo.movies.request(viewer.id,fixtureMovie,policy);
    f.repo.movies.request(other.id,fixtureMovie,policy);
    f.film.addOffer("original",1920);
    f.repo.jobs.admit({kind:"movie",targetId:request.targetId,reason:"initial"});
    await f.run();
    const api=issues(f,viewer.id);
    const subject={media:"movie" as const,tmdbId:fixtureMovie.tmdbId};
    const copy=(await api.list(subject)).copies![0]!;
    expect(screenIssueSchema.parse((await api.file(subject)).result).repairQueued).toBeUndefined();
    expect(screenIssueSchema.parse((await issues(f,f.user("visitor").id).file(subject,copy.key)).result).repairQueued).toBeUndefined();
    f.repo.movies.withdrawRequest(request.requestId);
    expect(screenIssueSchema.parse((await api.file(subject,copy.key)).result).repairQueued).toBeUndefined();
    expect(f.db.query("SELECT id FROM lifecycle_engine_events WHERE target LIKE 'defect:%'").values()).toEqual([]);
    expect(f.db.query("SELECT id FROM lifecycle_reported_defects").values()).toEqual([]);
    expect(f.db.query("SELECT reason FROM lifecycle_acquisitions").values()).toEqual([["initial"]]);
    expect(f.repo.jobs.listJobsByType("screen_issue_diagnosis")).toHaveLength(3);
    expect((await api.list(subject)).copies).toEqual([copy]);
    expect(f.film.stats.snatches).toBe(1);
  } finally { await f.close(); }
});

test("a movie report cannot substitute another viewer's profile or guess a copy", async () => {
  const f=await fixture();
  try {
    const viewer=f.user("viewer");
    const other=f.user("other");
    const first=f.repo.movies.request(viewer.id,fixtureMovie,policy);
    f.film.addOffer("original",1920);
    f.repo.jobs.admit({kind:"movie",targetId:first.targetId,reason:"initial"});
    await f.run();
    const second=f.repo.movies.request(other.id,fixtureMovie,{...policy,tiers:[{source:"web",resolution:2160}]});
    f.film.addOffer("uhd",3840);
    f.repo.jobs.admit({kind:"movie",targetId:second.targetId,reason:"initial"});
    await f.run();
    const api=issues(f,viewer.id);
    const subject={media:"movie" as const,tmdbId:fixtureMovie.tmdbId};
    const copies=(await api.list(subject)).copies!;
    expect(copies).toHaveLength(2);
    const standard=copies.find(copy=>copy.label.includes("1080p"))!;
    const ultra=copies.find(copy=>copy.label.includes("2160p"))!;
    expect((await api.file(subject)).error?.code).toBe(-32000);
    expect(screenIssueSchema.parse((await api.file(subject,ultra.key)).result).repairQueued).toBeUndefined();
    expect(f.db.query("SELECT reason FROM lifecycle_acquisitions WHERE reason='recovery'").values()).toEqual([]);
    expect(screenIssueSchema.parse((await api.file(subject,standard.key)).result).repairQueued).toBe(true);
    expect(f.db.query("SELECT target FROM lifecycle_engine_events WHERE target LIKE 'defect:%'").values())
      .toEqual([["defect:movie:"+first.targetId]]);
    expect((await api.list(subject)).copies).toEqual(copies);
  } finally { await f.close(); }
});

test("a single shared movie copy does not choose between two active profiles", async () => {
  const f=await fixture();
  try {
    const viewer=f.user("viewer");
    f.film.addOffer("original",1920);
    const publish=async (audioLanguages:string[]) => {
      const request=f.repo.movies.request(viewer.id,fixtureMovie,{...policy,audioLanguages});
      f.repo.jobs.admit({kind:"movie",targetId:request.targetId,reason:"initial"});
      await f.run();
      return f.repo.movies.target(request.targetId)!;
    };
    const first=await publish([]);
    const second=await publish(["en"]);
    expect(first.id).not.toBe(second.id);
    expect(first.active_version_id).not.toBeNull();
    expect(second.active_version_id).toBe(first.active_version_id);
    const api=issues(f,viewer.id);
    const subject={media:"movie" as const,tmdbId:fixtureMovie.tmdbId};
    const copies=(await api.list(subject)).copies!;
    expect(copies).toHaveLength(1);
    expect(screenIssueSchema.parse((await api.file(subject,copies[0]!.key)).result).repairQueued).toBeUndefined();
    expect(f.db.query("SELECT reason FROM lifecycle_acquisitions WHERE reason='recovery'").values()).toEqual([]);
    expect(f.db.query("SELECT id FROM lifecycle_engine_events WHERE target LIKE 'defect:%'").values()).toEqual([]);
    expect(f.film.stats.snatches).toBe(1);
  } finally { await f.close(); }
});
