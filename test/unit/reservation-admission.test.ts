import { expect, test } from "bun:test";
import { planAdmission, type Writer } from "@podible/engine/demand";

import { apply, emptySlice, step } from "@podible/engine/step";
import type { ReservationRequest } from "@podible/engine/values/engine";

const live: Writer = { id: 1, state: "live", outstanding: false };
const failed: Writer = { id: 2, state: "failed", outstanding: true };
const stopped: Writer = { id: 3, state: "cancelled", outstanding: false };

test("allocate once, then group only uncovered items unless approval requires the whole roster", () => {
  const state = emptySlice([{scope:"owners",id:"show",revision:"1"}]);
  const request: ReservationRequest = {
    work:"show",reason:"initial",intent:"ensure",limit:1,
    members:["a","b","c"].map(id=>({id,active:null})),
    owners:[{id:"existing",items:["a"],footprint:["a"],state:"live",outstanding:false}],
  };
  const run = (changes:Partial<ReservationRequest>)=>{
    const input = {id:"receipt",at:"2026-01-01T00:00:00.000Z",event:{kind:"reserve-items" as const,request:{...request,...changes}}};
    const decision = step(state,input);
    expect(decision.changes.map(c=>c.kind)).toEqual(["admit"]);
    expect(decision.effects).toEqual([]);
    expect(step(state,JSON.parse(JSON.stringify(input)))).toEqual(decision);
    return apply(state,decision).allocation!;
  };
  expect(run({})).toMatchObject({joined:["existing"],start:[["b"],["c"]],resume:[]});
  expect(run({signal:true})).toMatchObject({joined:["existing"],resume:[{id:"existing",action:"wake"}]});
  expect(run({reason:"upgrade"})).toMatchObject({joined:["existing"],start:[]});
  expect(()=>run({limit:0})).toThrow("Invalid acquisition limit");
  expect(()=>run({members:[request.members[0]!,request.members[0]!]})).toThrow("Invalid reservation snapshot");
});

test("the reducer distinguishes available, future, unsettled and replaceable items before reserving", () => {
  const state = emptySlice([{scope:"owners",id:"work",revision:"2"}]);
  const request:ReservationRequest = {work:"work",intent:"ensure",reason:"initial",
    members:[{id:"a",active:"v1"},{id:"b",eligibleAt:"2030-01-01",active:null},
      {id:"c",active:"v2"},{id:"d",active:null},{id:"e",active:null,group:"another"}],
    owners:[{id:"add",state:"failed",outstanding:true,items:["c"],footprint:["c"]},
      {id:"failed",state:"failed",outstanding:false,items:["d"],footprint:["d","other"]}]};
  const allocation=apply(state,step(state,{id:"event",at:"2026-01-01",event:{kind:"reserve-items",request}})).allocation;
  expect(allocation).toEqual({work:"work",reason:"initial",satisfied:["a","c"],deferred:["b"],
    joined:["add"],resume:[{id:"add",action:"retry"}],start:[["d"],["e"]],
    release:[{id:"failed",items:["d"],finish:false}]});
});

test("only an exact vacant roster can restart retained transfers after final withdrawal", () => {
  const state=emptySlice([{scope:"owners",id:"work",revision:"1"}]);
  const retained={id:"transfer-owner",state:"cancelled" as const,outstanding:true,retained:true,
    items:["a","b"],footprint:["a","b"]};
  const request:ReservationRequest={work:"work",reason:"initial",intent:"ensure",
    members:[{id:"a",active:null},{id:"b",active:null}],owners:[retained]};
  const run=(delta:Partial<ReservationRequest>)=>apply(state,step(state,{id:"event",at:"2026-01-01",
    event:{kind:"reserve-items",request:{...request,...delta}}})).allocation!;
  expect(run({})).toMatchObject({joined:["transfer-owner"],resume:[{id:"transfer-owner",action:"restart"}],start:[]});
  expect(run({members:[{id:"a",active:null}]}).resume).toEqual([]);
  expect(run({members:[{id:"a",active:null},{id:"b",active:"ready"}]}).resume).toEqual([]);
  expect(run({reason:"upgrade"}).resume).toEqual([]);
  expect(run({owners:[{...retained,retained:false}]}).resume).toEqual([]);
  expect(run({owners:[retained,{id:"live",items:["b"],footprint:["b"],state:"live",outstanding:true}]}))
    .toMatchObject({joined:["live"],resume:[],start:[["a"]]});
});

test("one request can join an existing batch, retry a publisher and need a new item", () => {
  expect(planAdmission([1,2,3,4], [
    {job: 1, items: [1,2], writers: [live]},
    {job: 2, items: [3], writers: [failed]},
    {job: 3, items: [4], writers: [{...failed,id:3,outstanding:false}]},
  ])).toEqual({
    joined:[1,2], needed:[4], actions:[{id:1,action:"wake"},{id:2,action:"retry"}],
  });
});

test("an ordered choice rejoins once and only with proof for every part", () => {
  const writers: Writer[] = [live,failed,{...stopped,retained:true},{id:4,state:"complete",outstanding:false}];
  expect(planAdmission([1,2], [
    {job: 1, items: [1], writers}, {job: 1, items: [2], writers},
  ])).toEqual({
    joined:[1], needed:[], actions:[{id:1,action:"wake"},{id:2,action:"retry"},{id:3,action:"restart"}],
  });
  for (const members of [[live,stopped], [failed,{...failed,outstanding:false}], [stopped], []]) {
    expect(planAdmission([1],[{job:1,items:[1],writers:members}]))
      .toEqual({joined:[],needed:[1],actions:[]});
  }
});

test("a failed writer cannot restart over a current owner or another resumed batch", () => {
  const pack = {job: 2, items: [1,2], writers:[failed]};
  const episode = {job: 1, items: [1], writers:[live]};
  expect(planAdmission([1],[pack,episode])).toEqual({joined:[1],needed:[],actions:[{id:1,action:"wake"}]});
  expect(() => planAdmission([2],[pack,episode])).toThrow("Overlapping");
  expect(() => planAdmission([1,2],[{...episode,writers:[{...failed,id:1}]},pack])).toThrow("Overlapping");
  expect(() => planAdmission([2],[
    {...pack,items:[2],footprint:["a","b"]},
    {...episode,items:[],footprint:["a"]},
  ])).toThrow("Overlapping");
});
