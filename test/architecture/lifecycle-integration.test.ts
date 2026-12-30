import { addressFor, configureDelivery, drainDeliveries, pendingDeliveries } from "../fixtures/notifications";
import { expect, spyOn, test } from "bun:test";
import { join } from "node:path";
import { mkdir, readFile, copyFile, writeFile } from "node:fs/promises";
import { Database } from "bun:sqlite";
import { createPodibleFetchHandler } from "../../src/http";
import * as openLibrary from "../../src/library/openlibrary";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { prepare, calls } from "./lifecycle-client";
import { replay } from "./lifecycle-replay";
import { assertStopped } from "../../scripts/stage-0b/architecture/observations";

import { ownership, query, stoppedCopy, worker } from "./lifecycle-probes";

// Optional, synthetic evidence only. Never copy a database or credentials.
async function capture(db:Database,root:string,scenario:string,results:object) {
  if (!process.env.STAGE1_CAPTURE) return;
  const target=join(process.env.STAGE1_CAPTURE,scenario);
  await mkdir(target,{recursive:true});
  for (const file of ["decisions.jsonl","external.jsonl"]) await copyFile(join(root,file),join(target,file));
  const committed=db.query(`SELECT acquisition_id,turn,at,event,facts,decision
    FROM lifecycle_engine_events ORDER BY acquisition_id,turn`).all();
  await writeFile(join(target,"observations.json"),JSON.stringify({
    scenario,origin:"fresh",bun:Bun.version,committed,ownership:ownership(db),results,
  },null,2));
}
const acquisitions=(db:Database)=>db.query<{ id: string; status: string }, []>(
  "SELECT id,status FROM lifecycle_acquisitions ORDER BY id").all();

test("Real requests share a decision path, reconcile accepted adds and expose exact playable files",async()=>{
  await using f=await fixture();
  const {db,repo,settings,root}=f;
  const book={title:"Low Tide",author:"Reed",openLibraryKey:"/works/OL42W"};
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  using lookup=spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({...book,identifiers:{openlibrary:book.openLibraryKey},series:[]});
  using metadata=spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const tv=fixtureTvCatalog(),entry=tv.entry();
  entry.episodes=entry.episodes.filter(ep=>ep.key==="tvdb:7001" || ep.key==="tvdb:7002");
  for(const ep of entry.episodes)ep.airDate="2020-01-01";
  tv.setEntry(entry);
  settings.libraryRoot=join(root,"books");
  settings.torznab=[{name:"Fixture",baseUrl:"https://tracker.invalid/api"}];
  Object.assign(settings.tv,{managedRoot:join(root,"tv"),plexSectionId:"9",plexViewPath:"/fixture/tv"});
  settings.movies.tmdbAccessToken="fixture";
  settings.notifications.delivery="live";
  Object.assign(settings.notifications.email,{host:"smtp.invalid",from:"podible@example.test",recipients:f.user.id+"=viewer@example.test"});
  repo.settings.updateSettings(settings);
  for(const dir of [settings.tv.managedRoot,settings.libraryRoot])await mkdir(dir,{recursive:true});
  const token=rpcToken(repo,f.user.id);
  const serve=createPodibleFetchHandler(db,Date.now(),null,{
    movieServices:createFixtureMovieServices(settings.movies.managedRoot).services,rpcProviders:{tv},
  });
  async function rpc(method:string,params={}) {
    const response=await serve(new Request("https://podible.invalid/rpc",{method:"POST",
      headers:{authorization:"Bearer "+token,"content-type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method,params})}));
    const body=await response.json() as {result:any,error?:unknown};
    if(body.error)throw Error(method+" "+JSON.stringify(body.error));
    expect(response.status).toBe(200);
    return body.result;
  }
  const volume=await rpc("library.create",{openLibraryKey:book.openLibraryKey});
  const film=await rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  const season=await rpc("tv.request",{tmdbId:70,seasonNumbers:[1]});
  expect(acquisitions(db)).toHaveLength(4);
  await prepare(root);
  const halted=await stoppedCopy(db,root,"stopped");
  const actionLog=()=>query(db,"SELECT acquisition_id,turn,json_extract(decision,'$.effects[0].action.kind') FROM lifecycle_engine_events ORDER BY acquisition_id,turn");
  try {
    for(let i=0;i<4;i++) {
      const signal=await worker(root,"crash");
      expect(signal).toBe("SIGKILL");
      expect(calls(root).filter(c=>c.kind==="accepted")).toHaveLength(i+1);
      await Bun.sleep(780);
      const pending=query(db,`SELECT acquisition_id || ':' || (turn+1)
        FROM lifecycle_engine_events e WHERE json_extract(decision,'$.effects[0].action.kind')='add'
        AND NOT EXISTS (SELECT 1 FROM lifecycle_engine_events later WHERE later.acquisition_id=e.acquisition_id
          AND later.turn>e.turn)`);
      // A fresh request can win the next lease before an interrupted acquisition.
      // Every outstanding add must reach the decision step before any client call.
      expect(pending.length).toBeGreaterThan(0);
      const paused=await stoppedCopy(db,root,"restart-"+i);
      expect(paused.filter(c=>c.kind!=="step")).toEqual([]);
      for (const [id] of pending)
        expect(paused.some(c=>c.kind==="step" && c.subject===id)).toBe(true);
    }
    await worker(root,"finish");
  } catch(error) { console.error({acquisitions:acquisitions(db),calls:calls(root).slice(-8),actions:actionLog().slice(-15)});throw error; }
  const live=calls(root);
  const accepted=live.filter(c=>c.kind==="accepted");
  expect(new Set(accepted.map(c=>c.subject)).size).toBe(4);
  expect(accepted).toHaveLength(4);
  const served=live.filter(c=>c.kind==="plex").map(c=>c.subject);
  expect(new Set(served).size).toBe(3);
  expect(live.filter(c=>c.kind==="search")).toHaveLength(4);
  expect(live.filter(c=>c.kind==="file-list")).toHaveLength(4);
  for(const add of accepted){
    const receipt=live.filter(c=>c.kind==="inspect-client" && c.subject===add.subject);
    expect(receipt).toHaveLength(1);
    expect(receipt[0].pid).not.toBe(add.pid);
  }
  for(const {id:acquisition,status} of acquisitions(db)){
    const first=(log:typeof live)=>log.filter(c=>c.kind==="step"&&c.subject.startsWith(acquisition+":"));
    const effects=(log:typeof live)=>log.filter(c=>c.kind!=="step").map(c=>c.kind);
    const actions=actionLog().filter(([id])=>id===acquisition).map(row=>row[2]);
    expect(actions.filter(x=>x==="add")).toHaveLength(1);
    expect(actions.filter(x=>x==="reconcile")).toHaveLength(1);
    expect(actions.filter(x=>x==="notify")).toHaveLength(1);
    expect(actions).not.toContain("assist");
    assertStopped({stepAttempts:first(live).length,effects:actions.filter((x):x is string=>typeof x==="string")},{stepAttempts:first(halted).length,effects:effects(halted)});
    expect(status).toBe("finished");
  }
  expect(live.filter(x=>["network","model"].includes(x.kind))).toHaveLength(0);
  expect(query(db,"SELECT id FROM lifecycle_transfers")).toHaveLength(4);
  expect(query(db,"SELECT key FROM app_state WHERE key LIKE 'notifications:delivery:v1:pending:%'")).toHaveLength(4);
  const {book:available}=await rpc("library.get",{bookId:volume.book.id});
  for(const [url,file] of [[available.playback.audio.streamUrl,"audio.m4b"],[available.playback.ebook.downloadUrl,"book.epub"]]){
    const reply=await serve(new Request(new URL(url,"https://podible.invalid").href,{headers:{authorization:"Bearer "+token}}));
    expect(reply.status).toBe(200);
    expect(Buffer.from(await reply.arrayBuffer()).equals(await readFile(join(root,file)))).toBe(true);
  }
  expect((await rpc("requests.get",{requestId:film.request.id})).request.available).toBe(true);
  const tvView=await rpc("tv.myRequest",{requestId:season.request.requestId});
  expect(tvView.request.availableEpisodes).toBe(2);
  expect(tvView.request.progress.episodeStates.map((e:{state:string})=>e.state)).toEqual(["ready","ready"]);
  expect(offline).not.toHaveBeenCalled();
  const replays=[];
  for(const {id:acquisition,status} of acquisitions(db)){
    const summary=await replay(db,acquisition);
    replays.push(summary);
    console.log(JSON.stringify({summary,actions:actionLog().filter(([id])=>id===acquisition).map(row=>row[2])}));
  }
  await capture(db,root,"requests",{replays,halted,bookId:volume.book.id,film:film.request.id,
    season:season.request.requestId,episodes:tvView.request.progress.episodeStates});
},90000);

test("The incumbent remains readable until the replacement has an exact Plex proof",async()=>{
  await using f=await fixture();
  const {db,repo,settings,root}=f;
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  settings.torznab=[{name:"Fixture",baseUrl:"https://tracker.invalid/api"}];
  settings.movies.tmdbAccessToken="fixture";
  repo.settings.updateSettings(settings);
  configureDelivery(repo,[f.user]);
  await prepare(root);
  const token=rpcToken(repo,f.user.id);
  const serve=createPodibleFetchHandler(db,Date.now(),null,{movieServices:createFixtureMovieServices(settings.movies.managedRoot).services});
  async function rpc(method:string,params:object) {
    const response=await serve(new Request("https://podible.invalid/rpc",{method:"POST",
      headers:{authorization:"Bearer "+token,"content-type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method,params})}));
    const body=await response.json() as {result:any,error?:unknown};
    if(body.error)throw Error(method+" "+JSON.stringify(body.error));
    return body.result;
  }
  const movie={tmdbId:fixtureMovie.tmdbId};
  const {request}=await rpc("movies.request",movie);
  const widths=async()=> (await rpc("movies.get",movie)).availableCopies.map((copy:{width:number})=>copy.width);
  await worker(root,"baseline");
  expect(await widths()).toEqual([1280]);
  // Direct email is deduplicated by request, the owner's push by acquisition.
  // Drain both, then prove the upgrade creates neither another delivery nor a new event.
  const {emails,pushes}=await drainDeliveries(repo,2);
  expect(emails.map(email=>email.to)).toEqual([[addressFor(f.user)]]);
  expect(pushes).toHaveLength(1);
  const events=()=>query(db,"SELECT key FROM app_state WHERE key LIKE 'notifications:delivery:v1:event:%' ORDER BY key");
  const baseline=events();
  expect(baseline).toHaveLength(2);
  const old=calls(root).find(row=>row.kind==="plex")!.subject;
  const oldLink=join(settings.movies.managedRoot,"views/plex/movies",old.slice(settings.movies.plexViewPath.length));
  await rpc("requests.checkUpgrade",{requestId:request.id});
  const upgrading=acquisitions(db).filter(a=>a.status==="open");
  expect(upgrading).toHaveLength(1);
  const upgrade=upgrading[0]!.id;
  const halted=await stoppedCopy(db,root,"upgrade-stop");
  expect(halted.filter(row=>row.kind==="step" && row.subject.startsWith(upgrade+":")).length).toBeGreaterThan(0);
  expect(halted.filter(row=>row.kind!=="step")).toEqual([]);
  await worker(root,"hold");
  expect(calls(root).filter(c=>c.kind==="accepted")).toHaveLength(2);
  expect(await widths()).toEqual([1280]);
  expect((await readFile(oldLink)).equals(await readFile(join(root,"small.mkv")))).toBe(true);
  expect(pendingDeliveries(db)).toEqual([]);
  expect(events()).toEqual(baseline);
  await Bun.sleep(5100);
  const verification=await stoppedCopy(db,root,"verification-stop");
  expect(verification.some(row=>row.kind==="step" && row.subject.startsWith(upgrade+":"))).toBe(true);
  expect(verification.filter(row=>row.kind!=="step")).toEqual([]);
  expect(await widths()).toEqual([1280]);
  await worker(root,"finish");
  expect(await widths()).toEqual([1920]);
  expect(acquisitions(db).find(a=>a.id===upgrade)?.status).toBe("finished");
  expect(calls(root).filter(c=>c.kind==="accepted")).toHaveLength(2);
  expect(pendingDeliveries(db)).toEqual([]);
  expect(events()).toEqual(baseline);
  expect(offline).not.toHaveBeenCalled();
  await capture(db,root,"upgrade",{request:request.id,halted,verification,oldLink,widths:await widths()});
},30000);
