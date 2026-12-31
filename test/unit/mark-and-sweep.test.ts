import { captureEngineTrace, observeEngine } from "@podible/lifecycle/engine-trace";
import { traceFixture } from "../fixtures/engine-history";
import { engineWorkSchema } from "@podible/lifecycle/engine-work";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { apply, emptySlice, step } from "@podible/engine/step";
import type { OwnershipGraph, ResourceRef, Input } from "@podible/engine/values/engine";
import { authorizeSweep, previewSweep, sweep } from "@podible/lifecycle/engine-decision";
import { engineCommitSchema } from "@podible/lifecycle/engine-commit";

const now = "2026-04-15T10:00:00.000Z";
const later = "2026-04-15T10:01:00.000Z";
const ref = (kind: ResourceRef["kind"], id: string): ResourceRef => ({ kind, id });
const item = ref("item","1"), other = ref("item","2"), version = ref("version","1");
const transfer = ref("transfer","1"), mirror = ref("transfer","2"), file = ref("file","1");
const old = ref("file","old"), writer = ref("acquisition","1"), output = ref("publication","1");
const all = [item,other,version,transfer,mirror,file,old,writer,output];
function graph(data: Partial<OwnershipGraph> = {}): OwnershipGraph {
  return {
    revision:"r1", complete:true,
    nodes:all.map(resource => ({...resource, managed:true})),
    // History records that transfer 1 supplied the bytes. Playback needs
    // those bytes but does not need the continued existence of transfer 1.
    edges:[
      {from:item,to:version},{from:other,to:version},{from:version,to:file},
      {from:output,to:version},{from:transfer,to:file},{from:mirror,to:file},
      {from:writer,to:old},{from:old,to:writer},
    ],
    roots:[{resource:item,reason:"demand"},{resource:mirror,reason:"seeding"}],
    ...data,
  };
}
const initial = (revision = "r1") => emptySlice([{scope:"owners",id:"collection",revision}]);
function collect(data:OwnershipGraph, candidates:readonly ResourceRef[], at = now): Input {
  return {id:"collect",at,event:{kind:"collect", graph:data, candidates}};
}

test("collection marks shared dependencies in one direction and collects only unrooted cycles", () => {
  const data = graph();
  const candidates = [file,transfer,mirror,old,writer];
  expect(sweep(data,candidates,now)).toEqual([writer,old,transfer]);
  const inFlight = graph({roots:[...data.roots,{resource:writer,reason:"writer"}]});
  expect(sweep(inFlight,candidates,now)).toEqual([transfer]);
  const reversed = graph({nodes:[...data.nodes].reverse(),roots:[...data.roots].reverse(),edges:[...data.edges].reverse()});
  const first = step(initial(), collect(data,candidates));
  expect(step(initial(),collect(reversed,[...candidates].reverse()))).toEqual(first);
  expect(apply(initial(),first).sweep?.resources).toEqual([writer,old,transfer]);
  // The same file is still required by the second registration after withdrawal.
  expect(sweep(graph({roots:[data.roots[1]!]}),[file,version],now)).toEqual([version]);
});

test("only a preview may drop demand and no preview releases another owner", () => {
  const roots = [{resource:item,reason:"demand"}] as const;
  const data = graph({roots});
  expect(previewSweep(data,[file],[item],now)).toEqual([file]);
  expect(sweep(data,[file],now)).toEqual([]);
  for (const reason of ["demand","retained","playback","publication","writer","independent","unresolved","foreign","seeding"] as const) {
    const resource = reason === "demand" || reason === "retained" ? other : output;
    const current = graph({roots:[...roots,{resource,reason,until:now}]});
    expect(previewSweep(current,[file],[item],later)).toEqual([]);
  }
  const input = { id:"preview",at:now,event:{kind:"collect",graph:data,candidates:[file],release:[item]} } as const;
  expect(step(initial(),input).changes[0]?.kind).toBe("preview-sweep");
  expect(step(initial(),input).effects).toEqual([]);
  expect(apply(initial(),step(initial(),input)).sweep).toBeUndefined();
});

test("missing ownership, truncated graphs, invalid clocks and stale grants never authorize a sweep", () => {
  const data = graph({roots:[]});
  const missing = ref("item","missing");
  const check = (bad:Partial<OwnershipGraph>)=>expect(sweep(graph({roots:[],...bad}),[file],now)).toEqual([]);
  check({complete:false});
  check({revision:""});
  check({nodes:[...data.nodes,file]});
  check({nodes:all});
  check({nodes:data.nodes.map(n=>n.kind==="transfer"?{...n,managed:false}:n)});
  check({edges:[{from:missing,to:file}]});
  check({edges:[{from:file,to:missing}]});
  check({roots:[{resource:missing,reason:"playback"}]});
  check({roots:[{resource:item,reason:"grace",until:"invalid"}]});
  expect(sweep(data,[file,missing],now)).toEqual([]);
  expect(sweep(data,[file,file],now)).toEqual([]);
  expect(sweep(data,[file],"2026-02-29T00:00:00.000Z")).toEqual([]);
  const input = collect(data,[file]);
  const decision = step(initial(),input);
  const before = apply(initial(),decision);
  expect(before.sweep?.resources).toEqual([file]);
  const stale = step(before,collect({...data,revision:"r2"},[file]));
  expect(apply(before,stale).sweep).toBeUndefined();
  const invalid = step(before,collect({...data,complete:false},[file]));
  expect(apply(before,invalid).sweep).toBeUndefined();
  expect(()=>apply(initial("r2"),decision)).toThrow("Stale decision");
  expect(step(initial("r2"),input).changes).toEqual([]);
  const changed = graph({revision:"r2",roots:[{resource:other,reason:"demand"}]});
  expect(sweep(changed,[file],now)).toEqual([]);
});

test("grace uses a retention wake, elapsed wall time cannot satisfy a seed commitment", () => {
  const data = graph({roots:[{resource:writer,reason:"grace",until:later},{resource:transfer,reason:"seeding",until:later}]});
  const candidates=[old,transfer,file];
  const decision = step(initial(),collect(data,candidates));
  expect(decision.wakes).toMatchObject([{why:"retention",at:later}]);
  expect(sweep(data,candidates,now)).toEqual([]);
  expect(sweep(data,candidates,later)).toEqual([old]);
});

test("only committed collection reservations write replayable evidence through the decision gateway", () => {
  using db = new Database(":memory:");
  db.exec(engineWorkSchema + engineCommitSchema);
  traceFixture(db);
  const data = graph({roots:[]});
  const rows = () => db.query<{state:string;event:string;at:string;id:string;decision:string},[]>(
    "SELECT state,event,at,event_id as id,decision FROM engine_trace").all();
  expect(previewSweep(data,[file],[item],now)).toEqual([file]);
  expect(sweep(data,[file],now)).toEqual([file]);
  expect(rows()).toHaveLength(0);
  expect(()=>authorizeSweep(db,data,[file],now)).toThrow("Unfenced");
  expect(()=>db.transaction(()=>{
    expect(authorizeSweep(db,data,[file],now)).toEqual([file]);
    throw Error("Reservation changed");
  })()).toThrow("Reservation changed");
  expect(rows()).toHaveLength(0);
  expect(db.transaction(()=>authorizeSweep(db,data,[file],now))()).toEqual([file]);
  expect(rows()).toHaveLength(1);
  const {state,event,id,at,decision} = rows()[0]!;
  expect(step(JSON.parse(state),{id,at,event:JSON.parse(event)})).toEqual(JSON.parse(decision));
});

test("tracing is bounded, optional and unable to rewrite or veto collection", () => {
  using db=new Database(":memory:");
  db.exec(engineWorkSchema+engineCommitSchema);
  const data=graph({roots:[]});
  const reserve=db.transaction(()=>authorizeSweep(db,data,[file],now));
  expect(reserve()).toEqual([file]);
  using trace=captureEngineTrace(db,3);
  expect(trace.entries).toEqual([]);
  for (let i=0;i<4;i++) expect(reserve()).toEqual([file]);
  expect(trace.entries.map(e=>e.kind)).toEqual(["decision","input","decision"]);
  trace.clear();
  expect(reserve()).toEqual([file]);
  expect(trace.entries.map(e=>e.kind)).toEqual(["input","decision"]);
  trace.stop();
  trace.clear();
  expect(reserve()).toEqual([file]);
  expect(trace.entries).toEqual([]);
  let observed=0;
  observeEngine(db,entry=>{
    observed++;
    if (entry.kind==="input" && entry.input.event.kind==="collect")
      entry.input.event.graph.complete=false;
    throw Error("diagnostic failure");
  });
  expect(reserve()).toEqual([file]);
  expect(reserve()).toEqual([file]);
  expect(observed).toBe(1);
  expect(data.complete).toBe(true);
  expect(db.query(`SELECT name FROM sqlite_schema WHERE name IN ('lifecycle_engine_events','engine_trace')`).all()).toEqual([]);
});
