import { expect, test } from "bun:test";
import { RejectedRelease } from "@podible/engine/acquisition";
import { CandidateHistory } from "@podible/engine/choices";
import { reviewedChoices, selectionCheckpoint } from "../../src/worker/selection";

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
    history,resume:checkpoint.cursor,fixed:false,offset:0,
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
    history,resume:checkpoint.cursor,fixed:false,offset:0,
    eligible:()=>true,members:key=>[{key}],
    async search() {
      history.record(new RejectedRelease("stalled","first"),"stop");
      return {choices:["another"],retain() { throw Error("Stale probe"); }};
    },
  });
  expect(await plan.canReplace(0)).toBe(false);
  expect(checkpoint.cursor().kind).toBe("stop");
});
