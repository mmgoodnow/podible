import { traceFixture } from "../fixtures/engine-history";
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
import { configuredTvCatalog } from "../../src/tv/catalog";
import * as audio from "../../src/library/media";
import * as engine from "@podible/engine/step";
import * as gateway from "@podible/lifecycle/engine-decision";
import { registrations } from "../../src/runtime/lifecycle-readers";
import { calls, external, feedSource, record } from "./lifecycle-client";

const [root,mode,clock]=process.argv.slice(2);
if(clock)setSystemTime(Number(clock));
if(process.env.DISCOVERY_CLOCK_MS)setSystemTime(Number(process.env.DISCOVERY_CLOCK_MS));
if(mode==="next-search")setSystemTime(new Date(Date.now()+31*60_000));
const db=openDatabase(join(root,"app.sqlite"));
const withTrace=!existsSync(join(root,"disable-trace"));
if (withTrace) traceFixture(db);
const getSettings=()=>settings(db).ensureSettings();
const config=getSettings();
const catalogPath=join(root,"tv-catalog.json");
if(existsSync(catalogPath)) {
  spyOn(configuredTvCatalog(config),"resolve").mockImplementation(async id=>{
    const entry=JSON.parse(readFileSync(catalogPath,"utf8"));
    if(entry.tmdbId!==id)throw Error("Wrong TV catalog lookup");
    record(root,"catalog-refresh",String(id));
    return entry;
  });
}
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
  const episode = kind === "tv" && / - (S\d+E\d+) - /.exec(serverPath)?.[1];
  const expected = episode && existsSync(join(root, episode + ".mkv")) ? episode + ".mkv"
    : mode === "baseline" ? "small.mkv" : "video.mkv";
  return readFileSync(file).equals(readFileSync(join(root,expected))) && mode!=="hold";
}
movies.library.verify=async (_movie,paths)=>paths.length===1 && served(paths[0],"movies");
tv.library.verify=async (_entry,files)=>files.length===1 && served(files[0].serverPath,"tv");
// Check the dispatch authority on the worker's actual connection. RSS
// interpretation can be repeated and runs within the page transaction.
let currentPage:string|undefined;
const readings=new Set<string>();
if (mode.startsWith("crash-shared-")) {
  const wanted=mode==="crash-shared-acquisition" ? "get-file-list" : mode==="crash-shared-reuse" ? "reuse-add" :
    mode==="crash-shared-rss" ? "read-listings" : "repair-view";
  const next=gateway.runEffect;
  spyOn(gateway,"runEffect").mockImplementation((decision,observe,commit,at)=>{
    const effect=decision.effects[0];
    if (effect?.action.kind===wanted) {
      const saved=wanted==="read-listings"
        ? db.inTransaction && readings.has(effect.id) && currentPage &&
          db.query("SELECT 1 FROM lifecycle_engine_receipts WHERE event_id=?").get(currentPage)
        : db.query(`SELECT 1 FROM lifecycle_engine_work WHERE decided=1 AND intent_id=?
          UNION ALL SELECT 1 FROM lifecycle_engine_targets WHERE decision->>'$.effects[0].id'=?`).get(effect.id,effect.id);
      if (!saved || (db.inTransaction && !["read-listings","repair-view"].includes(wanted))) throw Error("Action was not durably committed");
      record(root,"stopped-effect",wanted);
      process.kill(process.pid,"SIGKILL");
    }
    return Reflect.apply(next,gateway,[decision,observe,commit,at]);
  });
}
const original=engine.step;
function traced(...[state,input]:Parameters<typeof original>) {
  assertData(state);
  assertData(input);
  const event=input.event;
  if(event.kind==="arrived" || event.kind==="view-observed" || state.claims?.length) {
    // This uses the worker's own connection, so a later transaction rollback
    // cannot conceal early admission or effects.
    if (event.kind==="arrived") currentPage=input.id;
    const persisted=db.query<{premature:number;owned:number},[string,string,string]>(`SELECT
      EXISTS(SELECT 1 FROM lifecycle_engine_receipts WHERE event_id=?) OR
      EXISTS(SELECT 1 FROM lifecycle_engine_targets WHERE event_id=? AND decision IS NOT NULL) AS premature,
      EXISTS(SELECT 1 FROM lifecycle_engine_pending WHERE event_id=?) AS owned`).get(input.id,input.id,input.id);
    record(root,"library-step",JSON.stringify({id:input.id,kind:event.kind,
      premature:Boolean(persisted?.premature),owned:Boolean(persisted?.owned),
      acquisitions:db.query("SELECT id,reason FROM lifecycle_acquisitions ORDER BY id").values()}));
  } else {
    // Recover the acquisition and position directly from its saved observation.
    const cursor=db.query<{position:string},[string]>(
      "SELECT acquisition_id||':'||turn AS position FROM lifecycle_engine_pending WHERE event_id=?"
    ).get(input.id)?.position;
    record(root,"step",cursor ?? input.id);
  }
  if(mode==="stop")throw new Error("Stopped before lifecycle decision");
  const decision=original(state,input);
  assertData(decision);
  if (mode==="crash-shared-rss") for (const e of decision.effects) if (e.action.kind==="read-listings") readings.add(e.id);
  if ((mode==="crash-record-add" || mode==="crash-record-seed") && event.kind==="receipt" &&
      event.receipt.result.kind==="transfer" && decision.changes.some(c=>c.kind==="record-transfer")) {
    const kind=state.intents.find(i=>i.id===event.receipt.intent)?.action.kind;
    if (kind===(mode==="crash-record-add" ? "add" : "reuse-add")) {
      const pending=db.query(`SELECT 1 FROM lifecycle_engine_pending p
        JOIN lifecycle_engine_checkpoints c USING(acquisition_id)
        WHERE p.event_id=? AND c.decision->>'$.effects[0].id'=?
        UNION ALL SELECT 1 FROM lifecycle_engine_targets t, json_each(t.state,'$.intents') i
        WHERE t.event_id=? AND t.decision IS NULL AND i.value->>'$.id'=?`)
        .get(input.id,event.receipt.intent,input.id,event.receipt.intent);
      if (!db.inTransaction || !pending) throw Error("Expected a receipt awaiting projection under lock");
      record(root,"stopped-receipt",kind);
      process.kill(process.pid,"SIGKILL");
    }
  }
  if (mode==="crash-before-activation" && decision.changes.some(c=>c.kind==="activate")) {
    record(root,"interrupted-activation",JSON.stringify(decision.changes.filter(c=>c.kind==="activate")));
    process.kill(process.pid,"SIGKILL");
  }
  if ((mode==="crash-before-extension" || mode==="crash-after-verification") && decision.changes.some(c=>c.kind==="activate" && c.previous!==null))
    process.kill(process.pid,"SIGKILL");
  if (process.env.STAGE1_CAPTURE)
    appendFileSync(join(root,"decisions.jsonl"),JSON.stringify({pid:process.pid,state,input,decision})+"\n");
  return decision;
}
if (withTrace && !process.env.DISCOVERY_CLOCK_MS) spyOn(engine,"step").mockImplementation(traced);
if (existsSync(join(root,"trace-readings"))) {
  // Count actual reader calls independently of how they are journaled.
  for (const {reader} of Object.values(registrations)) {
    const read=reader.readListings.bind(reader);
    spyOn(reader,"readListings").mockImplementation((input,hints)=>{
      record(root,"read-listings",JSON.stringify({format:input.key.format,work:input.key.work,
        revision:input.key.revision,listings:input.listings.map(l=>l.id)}));
      return read(input,hints);
    });
  }
}
if (mode==="crash-after-verification") {
  const remux = audio.remuxAudio;
  spyOn(audio,"remuxAudio").mockImplementation(async (dir,files)=>{
    const result=await remux(dir,files);
    record(root,"verifying-audio",String(files.length));
    while (!existsSync(join(root,"finish-verification"))) await Bun.sleep(10);
    return result;
  });
}
const network=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected external request"));
external(root,mode);
const lifecycleReaders=existsSync(join(root,"catalog-enabled"))
  ? [(await import("../fixtures/album-family/lifecycle")).albumRegistration] : [];
if (mode === "fail-observed") {
  for (const {reader} of [...Object.values(registrations), ...lifecycleReaders]) {
    const read = reader.readFiles.bind(reader);
    spyOn(reader, "readFiles").mockImplementation((input, hints) => {
      if (input.key.stage === "observed") {
        record(root, "failed-reading", input.key.format);
        throw Error("Observed file reading interrupted");
      }
      return read(input, hints);
    });
  }
}
// Abort just the transaction acknowledging the completed upgrade. The next
// worker opens a different connection, so this trigger cannot fire twice.
if (mode==="lose-upgrade-completion") db.exec(`CREATE TEMP TRIGGER lose_completion BEFORE UPDATE OF status ON operations
  WHEN NEW.status='done' AND EXISTS (SELECT 1 FROM lifecycle_acquisitions a
    WHERE a.reason='upgrade' AND NEW.id='acquisition:'||a.id)
  BEGIN SELECT RAISE(ABORT,'Lost upgrade completion'); END`);
const tick=operationDispatcher({db,getSettings,movieServices:movies,tvServices:tv,downloadNetworkAvailable:async()=>true,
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
  const single=mode==="feed-gate" || mode==="movie-search-gate" || mode==="one-turn";
  for(let i=0;i<(single?1:40);i++){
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
