import { expect, test } from "bun:test";
import { dispatchAdmission, planAdmission, type Writer } from "@podible/engine/demand";

const live: Writer = { id: 1, state: "live", outstanding: false };
const failed: Writer = { id: 2, state: "failed", outstanding: true };
const stopped: Writer = { id: 3, state: "cancelled", outstanding: false };

test("allocate once, then group only uncovered items unless approval requires the whole roster", () => {
  const plan = planAdmission([1,2,3],[{job:1, items:[1], writers:[live]}]);
  const calls:string[] = [];
  const effects = {
    resume() { calls.push("resume"); },
    start(items:number[]) { calls.push("start:"+items); return items[0]!; },
  };
  for (const groups of [[[2]],[[2,3],[3]],[[2,3,1]],[[2,3],[]]]) {
    expect(() => dispatchAdmission(plan,{...effects,partition:()=>groups})).toThrow("Invalid acquisition partition");
    expect(calls).toEqual([]);
  }
  const approved = dispatchAdmission(plan,{...effects,wholeRoster:true});
  expect(approved.primary).toEqual({acquisition:1,shared:true});
  expect(calls).toEqual(["resume"]);
  calls.length = 0;
  const normal = dispatchAdmission(plan,{...effects,partition:items=>items.map(item=>[item])});
  expect(normal.all.map(row=>row.acquisition)).toEqual([1,2,3]);
  expect(normal.primary).toEqual({acquisition:2,shared:false});
  expect(calls).toEqual(["resume","start:2","start:3"]);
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
