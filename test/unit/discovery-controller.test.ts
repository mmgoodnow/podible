import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { z } from "zod";
import { RankingStore, rankingsSchema } from "@podible/lifecycle/rankings";
import { rankings } from "../../src/media/ranking";
import { reviewedPage, RejectedRelease } from "@podible/engine/acquisition";
import { CandidateHistory } from "@podible/engine/choices";
import { probeReplacement, selectionCheckpoint } from "../../src/worker/selection";

const unexpected = ():never => { throw Error("Unexpected provider call or approval"); };
const policy = {
  discovery:{attempt:(n:number)=>n},position:(n:number)=>n,
  probe:probeReplacement,fixed:false,eligible:()=>true,members:(key:string)=>[{key}],
  search:unexpected,
  async assess(key:string) { return {release:key,parts:[{key}],groupKey:key,pin:unexpected}; },
};

const initial = {position:0,key:"first",rankingId:"original"};

test("replay does not write another approval and a probe only revises the rejection",async () => {
  const writes:string[] = [];
  const history = new CandidateHistory([],undefined,{
    select:row => writes.push("select:"+row.rankingId),
    reject:(_,action,row) => writes.push(action+":"+row?.rankingId),
  });
  const checkpoint = selectionCheckpoint(history,"scope");
  checkpoint.save(initial);
  checkpoint.save(initial);
  expect(()=>checkpoint.save({...initial,rankingId:"changed"})).toThrow("committed selection");
  const plan = reviewedPage<string,number,string>({...policy,checkpoint,restore:()=>({
    ...initial,first:0,attempts:["first"],
    reviewSaved:async () => ({choices:["another"]}),
    retain(rows) {
      expect(rows).toEqual(["another"]);
      writes.push("rank");
      return checkpoint.receipt({...initial,rankingId:"updated"},undefined);
    },
  })});
  expect(await plan.canReplace(0)).toBe(true);
  expect(writes).toEqual(["select:original"]);
  expect(history.checkpoint?.rankingId).toBe("original");
  history.record(new RejectedRelease("stalled","first"),"next");
  expect(writes).toEqual(["select:original","rank","next:updated"]);
  expect(checkpoint.cursor()).toMatchObject({kind:"advance",position:1,choice:{rankingId:"updated"}});
});

test("a fresh replacement cannot commit against a cursor that closed during search",async () => {
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"scope");
  checkpoint.save(initial);
  const plan = reviewedPage<string,number,string>({
    ...policy,checkpoint,initial:{position:0,first:0,attempts:["first"]},
    async search() {
      history.record(new RejectedRelease("stalled","first"),"stop");
      return {choices:["another"],retain() { throw Error("Stale probe"); }};
    },
  });
  expect(await plan.canReplace(0)).toBe(false);
  expect(checkpoint.cursor().kind).toBe("stop");
});

test("a later page reserves absolute positions and cannot replay another edition", async () => {
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"books");
  const page = reviewedPage<string,number,string>({
    ...policy,checkpoint,initial:{first:1,position:1,attempts:["edition","other"],rankingId:"ranking"},
  });
  await page.discovery.prepare(1,{kind:"fresh"});
  expect(await page.select(1,{kind:"fresh"})).toMatchObject({approval:{position:1,groupKey:"edition"}});
  checkpoint.save({key:"edition",position:1,rankingId:"ranking"});
  const cursor = checkpoint.cursor();
  if (cursor.kind !== "resume") throw Error("Expected a pinned edition");
  await page.discovery.prepare(1,cursor);
  expect(await page.select(1,cursor)).toMatchObject({approval:{existing:"ranking",groupKey:"edition"}});
  for (const change of [{key:"other"},{rankingId:"changed"}])
    await expect(page.select(1,{...cursor,choice:{...cursor.choice,...change}})).rejects.toThrow("Mismatched");
  await expect(page.select(2,cursor)).rejects.toThrow("Mismatched");
});

test("the selected row is immutable but only permitted alternatives survive advancement",async () => {
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"scope");
  checkpoint.save(initial);
  const page = reviewedPage<string,number,string>({
    ...policy,checkpoint,restore:()=>({...initial,first:0,attempts:["first","excluded","next"]}),
    accept:key=>key==="next",
  });
  for (const position of [0,1]) {
    const cursor = checkpoint.cursor();
    if (cursor.kind === "stop") throw Error("Unexpected stop");
    await page.discovery.prepare(position,cursor);
    expect(await page.select(position,cursor)).toMatchObject({
      release:position ? "next" : "first",approval:position ? {position} : {existing:"original"},
    });
    if (!position) history.record(new RejectedRelease("stalled","first"),"next");
  }
});

test("the stored group owns the rejected part and restores the next absolute position", () => {
  using db = new Database(":memory:");
  db.run(rankingsSchema);
  const store = new RankingStore(db);
  const pages = rankings(z.string().array(),z.number(),parts=>parts.map(key=>({key,id:"transfer:"+key})),part=>part);
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"scope");
  const reserve = pages.reserve(store,"job",checkpoint);
  const attempts = [["first","second"],["backup"]];
  const receipt = db.transaction(()=>reserve(1,attempts,1,1,"edition"))();
  expect(receipt).toMatchObject({key:"second",transferId:"transfer:second",choiceId:"edition",part:1});
  const rejection = new RejectedRelease("invalid-files","second");
  const restore = (choice:typeof receipt) => {
    const replay = new CandidateHistory([{offer:rejection,action:"next"}],choice);
    return pages.restore(store,"job",replay,()=>selectionCheckpoint(replay,"scope").cursor());
  };
  expect(restore(receipt)).toMatchObject({remaining:[["backup"]],cursor:{kind:"advance",position:2}});
  expect(()=>restore({...receipt,key:"first",transferId:"transfer:first"})).toThrow("Mismatched");
  expect(()=>restore({...receipt,part:0})).toThrow("Mismatched");
  expect(()=>restore({...receipt,position:2})).toThrow("Mismatched");
});

test("changed review rules invalidate only untouched candidates", async () => {
  for (const locked of [true,false]) {
    const history = new CandidateHistory([]);
    const checkpoint = selectionCheckpoint(history,"changed");
    const page = reviewedPage<string,number,string>({
      ...policy,checkpoint,initial:{...initial,first:0,attempts:["first"]},
      refill:{attached:false,rulesMatch:false,locked},
      async assess(key,_,origin) {
        expect(origin).toBe(locked ? "approved" : "fresh");
        return policy.assess(key);
      },
      async search() {
        if (locked) throw Error("Unresolved add was replaced");
        return {choices:["fresh"]};
      },
    });
    await page.discovery.prepare(0,{kind:"fresh"});
    expect(await page.select(0,{kind:"fresh"})).toMatchObject(locked ?
      {release:"first",approval:{existing:"original"}} : {release:"fresh",approval:{position:0}});
  }
});
