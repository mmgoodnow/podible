import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { z } from "zod";
import { RankingStore, rankingsSchema } from "@podible/lifecycle/rankings";
import { rankings } from "../../src/media/ranking";
import { AcquisitionSuspended, reviewedPage, RejectedRelease, type ReviewWindow } from "@podible/engine/acquisition";
import { CandidateHistory } from "@podible/engine/choices";
import { selectionCheckpoint } from "../../src/worker/selection";

const unexpected = ():never => { throw Error("Unexpected provider call or approval"); };
const policy = {
  discovery:{attempt:(n:number)=>n},position:(n:number)=>n,
  fixed:false,eligible:()=>true,members:(key:string)=>[{key}],
  search:unexpected,
  async assess(key:string) { return {release:key,parts:[{key}],groupKey:key,pin:unexpected}; },
};

const initial = {position:0,key:"first",rankingId:"original"};

for (const source of ["initial","read","search"] as const)
  test(source + ": two advances use one ranked window without changing the supplied snapshot", async () => {
    const history = new CandidateHistory([]);
    const checkpoint = selectionCheckpoint(history,"scope");
    const attempts = ["first","second","third"];
    Object.freeze(attempts);
    const seed = Object.freeze({...initial,first:0,attempts});
    const windows:ReviewWindow<string>[] = [];
    const origins:string[] = [];
    if (source !== "search") checkpoint.save(initial);
    const page = reviewedPage<string,number,string>({
      ...policy,checkpoint,
      initial:source === "initial" ? seed : undefined,
      read:source === "read" ? cursor => {
        expect(cursor.choice.key).toBe(attempts[cursor.choice.position]!);
        return Object.freeze({...seed,position:cursor.choice.position,rankingId:cursor.choice.rankingId});
      } : undefined,
      async search(first) {
        expect(source).toBe("search");
        expect(first).toBe(0);
        return {choices:attempts};
      },
      async assess(key,position,origin,window) {
        expect(window.attempts).not.toBe(attempts);
        expect(window.attempts[window.index]).toBe(key);
        expect(window.position).toBe(position);
        windows.push(window);
        origins.push(origin);
        return {release:key,parts:[{key}],pin:()=>"ranking:"+key};
      },
    });
    for (const [position,key] of attempts.entries()) {
      const cursor = checkpoint.cursor();
      if (cursor.kind === "stop") throw Error("Unexpected stop");
      await page.discovery.prepare(position,cursor);
      const selected = await page.select(position,cursor);
      if (typeof selected === "string" || !("approval" in selected)) throw Error("Missing selection");
      expect(selected.release).toBe(key);
      const {approval} = selected;
      if ("pin" in approval) approval.checkpoint.save({position:approval.position,key,rankingId:approval.pin()!});
      expect(history.checkpoint?.position).toBe(position);
      if (position < 2) history.record(new RejectedRelease("invalid-files",key),"next");
    }
    expect(windows).toEqual(attempts.map((_,position)=>({first:0,position,index:position,attempts})));
    expect(origins).toEqual([source === "search" ? "fresh" : "approved","saved","saved"]);
    expect(seed.position).toBe(0);
  });

test("a stalled replacement is speculative until rejection, then owns the next absolute position",async () => {
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"scope");
  checkpoint.save({...initial,position:1});
  const seed = Object.freeze({...initial,first:1,position:1,attempts:["first"]});
  Object.freeze(seed.attempts);
  const saved:string[][] = [];
  const page = reviewedPage<string,number,string>({
    ...policy,checkpoint,initial:seed,
    async search(first,distinct) {
      expect(first).toBe(2);
      expect(distinct!({key:"first"})).toBe(false);
      return {choices:["backup","over-budget"],retain:rows=>saved.push(rows)};
    },
    async assess(key,_,origin,window) {
      expect(origin).toBe("saved");
      expect(window).toEqual({first:2,position:2,index:0,attempts:["backup"]});
      return policy.assess(key);
    },
  });
  expect(await page.canReplace(1)).toBe(true);
  expect(saved).toEqual([]);
  expect(checkpoint.cursor().kind).toBe("resume");
  history.record(new RejectedRelease("stalled","first"),"next");
  expect(saved).toEqual([["backup"]]);
  const cursor = checkpoint.cursor();
  if (cursor.kind !== "advance") throw Error("Expected a committed advance");
  await page.discovery.prepare(2,cursor);
  expect(await page.select(2,cursor)).toMatchObject({release:"backup",approval:{position:2}});
  expect(await page.canReplace(2)).toBe(false);
});

test("a restarted backup keeps its offsets after an unselected rejection leaves the cursor behind", async () => {
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"scope");
  checkpoint.save(initial);
  history.record(new RejectedRelease("stalled","first"),"next");
  const attempts = [{key:"second"},{key:"third"}];
  const page = reviewedPage<{key:string},number,string>({
    ...policy,checkpoint,initial:{first:1,position:1,attempts},members:row=>[row],
    async assess(row,position,origin,window) {
      expect(origin).toBe("saved");
      expect(window.first).toBe(1);
      expect(window.index).toBe(position-1);
      if (position === 1) {
        // Even a consumer retaining and modifying its copy cannot alter the queue.
        window.attempts[1]!.key = "wrong";
        window.attempts.pop();
        return new RejectedRelease("not-improved",row.key);
      }
      return policy.assess(row.key);
    },
  });
  const cursor = checkpoint.cursor();
  if (cursor.kind !== "advance") throw Error("Missing stalled selection");
  await page.discovery.prepare(1,cursor);
  const denial = await page.select(1,cursor);
  if (!(denial instanceof RejectedRelease)) throw Error("Expected a rejected alternative");
  history.record(denial,"next");
  expect(checkpoint.cursor()).toEqual(cursor);
  await page.discovery.prepare(2,cursor);
  expect(await page.select(2,cursor)).toMatchObject({release:"third",approval:{position:2}});
  expect(attempts).toEqual([{key:"second"},{key:"third"}]);
});

test("a replacement probe requires evidence of the exact pinned ranking", async () => {
  const checkpoint = selectionCheckpoint(new CandidateHistory([]),"scope");
  checkpoint.save(initial);
  for (const mismatch of [{rankingId:"other"},{position:1}]) {
    const page = reviewedPage<string,number,string>({
      ...policy,checkpoint,read:cursor=>({first:0,...cursor.choice,attempts:["first","second"],...mismatch}),
    });
    await expect(page.canReplace(0)).rejects.toThrow("Mismatched selection checkpoint");
  }
});

test("a denied or suspended replacement cannot disturb the approved row",async () => {
  const history = new CandidateHistory([]);
  const checkpoint = selectionCheckpoint(history,"scope");
  checkpoint.save(initial);
  let calls = 0;
  const page = reviewedPage<string,number,string>({
    ...policy,checkpoint,initial:{...initial,first:0,attempts:["first"]},
    async search() {
      if (++calls === 1) throw new AcquisitionSuspended("cooldown");
      return {choices:["first"],retain:unexpected};
    },
  });
  await expect(page.canReplace(0)).rejects.toThrow("cooldown");
  expect(await page.canReplace(0)).toBe(false);
  const cursor = checkpoint.cursor();
  if (cursor.kind !== "resume") throw Error("Lost the original selection");
  await page.discovery.prepare(0,cursor);
  expect(await page.select(0,cursor)).toMatchObject({release:"first",approval:{existing:"original"}});
  expect(history.entries).toEqual([]);
});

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
  const plan = reviewedPage<string,number,string>({...policy,checkpoint,read:()=>({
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
    ...policy,checkpoint,initial:{...initial,first:0,attempts:["first"]},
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
    ...policy,checkpoint,read:()=>({...initial,first:0,attempts:["first","excluded","next"]}),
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
