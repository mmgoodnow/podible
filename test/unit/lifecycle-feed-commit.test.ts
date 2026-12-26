import { expect, test } from "bun:test";
import { admissionEligibility } from "@podible/engine/demand";
import { step } from "@podible/engine/step";
import type { FeedInput, FeedState } from "@podible/engine/values/engine";
import { recordFeedDecision, type FeedCommit } from "@podible/lifecycle/engine-journal";
import { openDatabase } from "../../src/db";
import { defaultPolicy } from "../../src/media/lifecycle-policy";
import { reserveFeed } from "../../src/runtime/persistence/engine-feed-storage";
import { routeFeed } from "../../src/runtime/persistence/engine-feed";
import { projectCatalog } from "../../src/runtime/persistence/engine-request";
import { registrationFor } from "../../src/worker/lifecycle/readers";
import { testStores } from "../fixtures/stores";

function application(db: ReturnType<typeof openDatabase>) {
  const repo = testStores(db);
  const id = repo.catalog.createBook({title:"Atlas",author:"Taylor"}).id;
  const source = repo.jobs.createJob({ type:"book_feed_match", payload:{releaseIds:[1]} });
  const item = "ebook:" + id, work = "book:" + id;
  const { catalog, format } = projectCatalog(db, work, "ebook", [item]);
  const registration = registrationFor(format);
  const { fields, schema, readerVersion:reader } = registration;
  const at = "2026-01-01T00:00:00.000Z";
  const input: FeedInput = {
    id:"arrival",at,event:{kind:"consider",reading:registration.reader.readListings({
      catalog,key:{kind:"listings",work,format,reader,schema,catalog:catalog.revision,batch:"arrival",revision:"1"},
      listings:[{id:"offer",revision:"1",title:"Atlas Taylor EPUB",labels:[],
        foundBy:[{via:"feed",entry:"1",endpoint:"test",transport:"rss",firstSeenAt:at}]}],
    })},
  };
  const state: FeedState = {
    catalog:{work,revision:catalog.revision,items:catalog.items,fields,queries:[]},
    policy:defaultPolicy(catalog,registration),items:[{item,active:null,owners:[]}],
  };
  const decision=step(state,input);
  expect(decision.changes).toEqual([{item,kind:"open",reason:"initial"}]);
  const record = <T>(apply:(commit:FeedCommit)=>T) => recordFeedDecision(db, source.id, String(id), state, input, decision, apply);
  const apply = (commit:FeedCommit) => reserveFeed(db, repo.jobs, "ebook", id, [{item,request:id}], commit);
  const counts = () => [db.query("SELECT id FROM lifecycle_engine_feed_decisions").all().length,
    repo.jobs.listJobsByType("acquire").length];
  return {record,apply,counts};
}

test("a discovery receipt authorizes only the recorded change once within its synchronous transaction", () => {
  using db = openDatabase(":memory:");
  const {record,apply,counts}=application(db);
  expect(()=>record(apply)).toThrow("Unfenced");
  let escaped:FeedCommit;
  expect(db.transaction(()=>record(commit=>{
    escaped=commit;
    expect(()=>apply({...commit})).toThrow("Stale");
    const owners = apply(commit);
    expect(()=>apply(commit)).toThrow("Stale");
    return owners;
  }))()).toHaveLength(1);
  expect(()=>db.transaction(()=>apply(escaped))()).toThrow("Stale");
  expect(counts()).toEqual([1,1]);
});

test("a lost reservation rolls back both the decision and its grant, even before the next microtask", () => {
  using db = openDatabase(":memory:");
  const {record,apply,counts}=application(db);
  let escaped:FeedCommit;
  expect(()=>db.transaction(()=>record(commit=>{
    escaped=commit;
    apply(commit);
    throw Error("Injected failure after opening");
  }))()).toThrow("Injected failure");
  expect(()=>db.transaction(()=>apply(escaped))()).toThrow("Stale");
  expect(counts()).toEqual([0,0]);
  expect(()=>db.transaction(()=>record(async commit=>{escaped=commit;}))()).toThrow("Asynchronous");
  expect(()=>db.transaction(()=>apply(escaped))()).toThrow("Stale");
  expect(counts()).toEqual([0,0]);
  db.transaction(()=>record(apply))();
  expect(counts()).toEqual([1,1]);
  // An owner was opened after this input. Reusing the old snapshot must
  // fail instead of redirecting the command to an unapproved existing job.
  expect(()=>db.transaction(()=>record(apply))()).toThrow("Changed feed owner");
  expect(counts()).toEqual([1,1]);
});

test("changing a nested admission reason invalidates the saved authorization", () => {
  using db = openDatabase(":memory:");
  const {record,apply,counts}=application(db);
  expect(()=>db.transaction(()=>record(commit=>{
    Object.assign(commit.decision.changes[0]!,{reason:"upgrade"});
    apply(commit);
  }))()).toThrow("Stale");
  expect(counts()).toEqual([0,0]);
});

test("an eligible copy satisfies ordinary demand while recovery and approved replacements can still proceed", () => {
  const members = [
    {id:"ready",active:"one",eligibility:"eligible"},
    {id:"mismatch",active:"two",eligibility:"ineligible"},
    {id:"unknown",active:"three",eligibility:"needs-verification"},
    {id:"future",active:null,eligibleAt:"2026-02-01T00:00:00Z"},
    {id:"undated",active:null,eligibleAt:null},
  ] as const;
  const at = Date.parse("2026-01-01T00:00:00Z");
  expect(admissionEligibility(members,"ensure","initial",at)).toEqual({
    satisfied:new Set(["ready"]),deferred:["future","undated"],wholeRoster:false,
  });
  for (const reason of ["recovery","upgrade"] as const)
    expect(admissionEligibility(members,"ensure",reason,at).satisfied.size).toBe(0);
  expect(admissionEligibility(members,"attempt","initial",at).satisfied.size).toBe(0);
});

test("a feed batch wakes the exact shared TV owner and opens only the unreserved episode", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const catalog = { key: "tvdb:506", tvdbId: 506, tmdbId: null, title: "Orchard", aliases: [], year: 2020,
    anime: false, relations: [], episodes: [1, 2, 3].map(id => ({ key: "tvdb:" + (50600 + id), title: "Episode " + id,
      airDate: "2020-01-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 1, episode: id, absolute: id }] })) };
  function viewer(username:string, count:number) {
    const user = repo.identity.upsertUser({provider:"local",providerUserId:username,username});
    return repo.tv.request(user.id,catalog,repo.settings.ensureSettings().movies.qualityPolicy,
      catalog.episodes.slice(0,count).map(ep => ep.key));
  }
  const first = viewer("first",2);
  const existing = repo.jobs.admit({kind:"tv",requestId:first.requestId,reason:"initial",seasons:true});
  const owner = existing.primary!.acquisition.jobId;
  const second = viewer("second",3);
  const at = new Date().toISOString();
  repo.releaseInbox.ensureFeed("catalog","test","tv",at);
  const ids = repo.releaseInbox.ingest("catalog",[1,2,3].map(index => ({
    title:"Orchard S01E0"+index+" 1080p", mediaType:"tv" as const, provider:"test", sizeBytes:100,
    url:"https://index.invalid/"+index, guid:String(index), infoHash:null, seeders:1, leechers:0, raw:{},
  })),at);
  const source = repo.jobs.createJob({type:"tv_feed_match",payload:{releaseIds:ids}});
  const route = db.transaction(()=>routeFeed(db,repo.jobs,registrationFor("tv"),"tv",source.id,ids));
  expect(route()).toBe(false);
  const jobs = repo.jobs.listJobsByType("tv_acquire");
  expect(jobs).toHaveLength(2);
  const other = jobs.find(j => j.id !== owner)!.id;
  const reservations = () => db.query(`SELECT m.item_id,j.id FROM lifecycle_acquisition_items m
    JOIN jobs j ON j.acquisition_id=m.acquisition_id WHERE m.reserved=1 ORDER BY m.item_id`).values();
  const expected = second.episodeIds.map((id,i) => ["tv:"+second.targetId+":"+id,i===2?other:owner]);
  expect(reservations()).toEqual(expected);
  expect(db.query(`SELECT json_extract(value,'$.kind') FROM lifecycle_engine_feed_decisions,
    json_each(decision,'$.changes') ORDER BY json_extract(value,'$.item')`).values()).toEqual([["deliver"],["deliver"],["open"]]);
  expect(route()).toBe(false);
  expect(reservations()).toEqual(expected);
  expect(repo.jobs.listJobsByType("tv_acquire")).toHaveLength(2);
  expect(db.query("SELECT job_id,count(*) FROM lifecycle_engine_deliveries GROUP BY job_id ORDER BY job_id").values())
    .toEqual([[owner,3],[other,3]]);
});

test("independently approved episodes can span seasons while an explicit upgrade holds its full roster", () => {
  function reserve(independent:boolean) {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const user = repo.identity.upsertUser({provider:"local",providerUserId:"viewer",username:"viewer"});
    const catalog = { key: "tvdb:308", tvdbId: 308, tmdbId: null, title: "Glades", aliases: [], year: 2020,
      anime: false, relations: [], episodes: [1,2].map(season => ({ key: "tvdb:" + (30800 + season), title:"Premiere",
        airDate:"2020-01-01",runtimeMinutes:24,numbering:[{scheme:"tvdb:aired",season,episode:1,absolute:season}] })) };
    const {requestId,episodeIds} = repo.tv.request(user.id,catalog,repo.settings.ensureSettings().movies.qualityPolicy,
      catalog.episodes.map(ep=>ep.key));
    const receipt = repo.jobs.admit({kind:"tv",requestId,episodes:episodeIds,reason:"upgrade",seasons:independent});
    return receipt.all.map(({acquisition}) =>
      db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1").values(acquisition.id).length);
  }
  expect(reserve(false)).toEqual([2]);
  expect(reserve(true)).toEqual([1,1]);
});
