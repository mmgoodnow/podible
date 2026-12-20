import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { z } from "zod";
import { RankingStore, rankingsSchema } from "@podible/lifecycle/rankings";
import { rankings } from "../../src/media/ranking";
import { reviewedChoices, RejectedRelease } from "@podible/engine/acquisition";
import { CandidateHistory } from "@podible/engine/choices";
import { probeReplacement, selectionCheckpoint } from "../../src/worker/selection";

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
  const plan = reviewedChoices<string>(() => ({
    current:"first",remaining:[],
    reviewSaved:async () => ({choices:["another"]}),
    retain(rows) {
      expect(rows).toEqual(["another"]);
      writes.push("rank");
      return checkpoint.receipt({...initial,rankingId:"updated"},undefined);
    },
  }),{
    probe:probeReplacement,checkpoint,resume:checkpoint.cursor,fixed:false,offset:0,
    eligible:()=>true,members:key=>[{key}],
    async search() { throw Error("Saved source already suffices"); },
  });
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
  const plan = reviewedChoices(["first"],{
    probe:probeReplacement,checkpoint,resume:checkpoint.cursor,fixed:false,offset:0,
    eligible:()=>true,members:key=>[{key}],
    async search() {
      history.record(new RejectedRelease("stalled","first"),"stop");
      return {choices:["another"],retain() { throw Error("Stale probe"); }};
    },
  });
  expect(await plan.canReplace(0)).toBe(false);
  expect(checkpoint.cursor().kind).toBe("stop");
});

test("a later page reserves absolute positions and cannot replay another edition", () => {
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"books");
  const policy = {probe:probeReplacement,checkpoint,first:1,offset:0,resume:checkpoint.cursor,fixed:false,
    eligible:()=>true,members:(key:string)=>[{key}]};
  const page = reviewedChoices(["edition","other"],policy);
  const pin = () => "ranking";
  const reservation = page.select(0,{kind:"fresh"}).approve({groupKey:"edition",pin});
  expect(reservation).toMatchObject({position:1,groupKey:"edition"});
  checkpoint.save({key:"edition",position:1,rankingId:"ranking"});
  const cursor = checkpoint.cursor();
  if (cursor.kind !== "resume") throw Error("Expected a pinned edition");
  const {approve} = page.select(0,cursor);
  expect(approve({existing:"ranking",groupKey:"edition",pin})).toEqual({existing:"ranking",groupKey:"edition"});
  expect(()=>approve({existing:"ranking",groupKey:"other",pin})).toThrow("Mismatched");
  expect(()=>approve({existing:"changed",groupKey:"edition",pin})).toThrow("Mismatched");
  expect(()=>page.select(1,cursor)).toThrow("Mismatched");
});

test("the selected row is immutable but only permitted alternatives survive advancement",async () => {
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"scope");
  checkpoint.save(initial);
  const page = reviewedChoices<string>(()=>({current:"first",remaining:["excluded","next"]}),{
    probe:probeReplacement,checkpoint,offset:0,resume:checkpoint.cursor,fixed:false,
    eligible:()=>true,members:key=>[{key}],
  });
  const unexpected = () => { throw Error("Unexpected provider call or approval"); };
  for (const position of [0,1]) {
    const cursor = checkpoint.cursor();
    if (cursor.kind === "stop") throw Error("Unexpected stop");
    await page.prepare(position,cursor,key=>key==="next",unexpected);
    const selected = page.select(position,cursor);
    expect(selected.choice).toBe(position ? "next" : "first");
    expect(selected.approve({pin:unexpected})).toMatchObject(position ? {position} : {existing:"original"});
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
