import { setSystemTime, spyOn } from "bun:test";
import { join, relative, sep } from "node:path";
import { appendFileSync, existsSync, readFileSync, realpathSync } from "node:fs";
import { openDatabase } from "../../src/db";
import { settings } from "../../src/runtime/persistence/accounts";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { assertData } from "../../scripts/stage-0b/architecture/observations";
import { createFixtureMovieServices } from "../fixtures/movie-services";
import { fixtureServices } from "../fixtures/tv-services";
import { probeVideo } from "../../src/media/probe-video";
import * as engine from "@podible/engine/step";
import type { FeedDecision, FeedInput, FeedState } from "@podible/engine/values/engine";
import { calls, external, feedSource, record } from "./lifecycle-client";

const [root,mode,clock]=process.argv.slice(2);
if(clock)setSystemTime(Number(clock));
if(process.env.DISCOVERY_CLOCK_MS)setSystemTime(Number(process.env.DISCOVERY_CLOCK_MS));
if(mode==="next-search")setSystemTime(new Date(Date.now()+31*60_000));
const db=openDatabase(join(root,"app.sqlite"));
const getSettings=()=>settings(db).ensureSettings();
const config=getSettings();
const movies=createFixtureMovieServices(config.movies.managedRoot).services;
const tv=fixtureServices(config.tv.managedRoot).services;
movies.probe=tv.probe=probeVideo;
// Exercise the Plex protocol at its external boundary. Resolve what the
// server can actually read from its view, independently of the engine proof.
function served(serverPath:string, kind:"movies"|"tv") {
  const {managedRoot,plexViewPath}=config[kind];
  const view=join(managedRoot,"views","plex",kind);
  const file=realpathSync(join(view,relative(plexViewPath,serverPath)));
  if (!serverPath.startsWith(plexViewPath+"/") || !file.startsWith(join(managedRoot,"objects")+sep))
    throw Error("Wrong server view");
  record(root,"plex",serverPath);
  return readFileSync(file).equals(readFileSync(join(root,mode==="baseline"?"small.mkv":"video.mkv"))) && mode!=="hold";
}
movies.library.verify=async (_movie,paths)=>paths.length===1 && served(paths[0],"movies");
tv.library.verify=async (_entry,files)=>files.length===1 && served(files[0].serverPath,"tv");
const original=engine.step;
function traced(state:FeedState,input:FeedInput):FeedDecision;
function traced(...args:Parameters<typeof original>):ReturnType<typeof original>;
function traced(...[state,input]:[FeedState,FeedInput]|Parameters<typeof original>) {
  assertData(state);
  assertData(input);
  if(input.event.kind==="consider") {
    // Observe the real connection *before* the reducer runs. A rollback alone
    // could hide a reservation made by the caller earlier in this transaction.
    record(root,"consider",JSON.stringify({id:input.id,
      acquisitions:db.query("SELECT id,reason FROM lifecycle_acquisitions ORDER BY id").values()}));
  } else record(root,"step",input.id);
  if(mode==="stop")throw new Error("Stopped before lifecycle decision");
  const {event}=input;
  const decision="items" in state && event.kind==="consider" ? original(state,{...input,event}) :
    !("items" in state) && event.kind!=="consider" ? original(state,{...input,event}) : null;
  if(!decision)throw Error("Mismatched lifecycle state and event");
  assertData(decision);
  if (mode==="crash-before-extension" && decision.changes.some(c=>c.kind==="activate" && c.previous!==null))
    process.kill(process.pid,"SIGKILL");
  if (process.env.STAGE1_CAPTURE)
    appendFileSync(join(root,"decisions.jsonl"),JSON.stringify({pid:process.pid,state,input,decision})+"\n");
  return decision;
}
if (!process.env.DISCOVERY_CLOCK_MS) spyOn(engine,"step").mockImplementation(traced);
const network=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected external request"));
external(root,mode);
const lifecycleReaders=existsSync(join(root,"catalog-enabled"))
  ? [(await import("../fixtures/album-family/lifecycle")).albumRegistration] : [];
const tick=operationDispatcher({db,getSettings,movieServices:movies,tvServices:tv,
  lifecycleReaders,...feedSource(root),
  modelProvider:{getModel(){record(root,"model","unexpected");throw Error("Forbidden model call")}}},
  {leaseMs:700});
try {
  if(mode==="search-gate") {
    // Two overlapping ticks on the same dispatcher and SQLite connection,
    // just as the background worker can run another admitted operation.
    const first=tick();
    while(!existsSync(join(root,"match-push")))await Bun.sleep(10);
    record(root,"match-tick","tv");
    const second=tick();
    if(!(await first) || !(await second))throw Error("Expected search and feed match admissions");
  }
  for(let i=0;i<(mode==="feed-gate"?1:40);i++){
    try { if(!await tick())break; }
    catch(error) {
      if(mode==="stop" && String(error).includes("Stopped before lifecycle decision"))continue;
      throw error;
    }
  }
  if(mode==="search-gate") {
    // Keep the upstream response alive long enough to observe late completion.
    while(!calls(root).some(c=>c.kind==="search-released"))await Bun.sleep(10);
    await Bun.sleep(0);
    while(await tick()) {}
  }
} finally {
  db.close();
  if(network.mock.calls.length) throw Error("Worker attempted a live network call");
}
