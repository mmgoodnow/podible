import { traceFixture } from "../fixtures/engine-history";
import { expect, test } from "bun:test";
import { admissionEligibility } from "@podible/engine/demand";
import { emptySlice, step } from "@podible/engine/step";
import type { Input, Slice } from "@podible/engine/values/engine";
import type { Commit } from "@podible/lifecycle/engine-commit";
import { openDatabase } from "../../src/db";
import { defaultPolicy } from "../../src/media/lifecycle-policy";
import { decide } from "@podible/lifecycle/engine-decision";
import { projectAssignments } from "../../src/runtime/persistence/engine-feed-storage";
import { acceptFeed, arrival } from "../../src/runtime/persistence/engine-intake";
import { retainedFeed, routeFeed } from "../../src/runtime/persistence/engine-feed";
import { projectCatalog } from "../../src/runtime/persistence/engine-request";
import { registrationFor } from "../../src/runtime/lifecycle-readers";
import { fixtureMovie } from "../fixtures/movie-services";
import { testStores } from "../fixtures/stores";

function application(db: ReturnType<typeof openDatabase>) {
  const repo = testStores(traceFixture(db));
  const id = repo.catalog.createBook({title:"Atlas",author:"Taylor"}).id;
  const source = repo.jobs.schedule({ type:"book_feed_match", payload:{releaseIds:[1]} });
  const item = "ebook:" + id, work = "book:" + id;
  const { catalog, format } = projectCatalog(db, work, "ebook", [item]);
  const registration = registrationFor(format);
  const { fields, schema, readerVersion:reader } = registration;
  const at = "2026-01-01T00:00:00.000Z";
  const key={kind:"listings" as const,work,format,reader,schema,catalog:catalog.revision,batch:"arrival",revision:"1"};
  const reading = registration.reader.readListings({
    catalog,key,
    listings:[{id:"offer",revision:"1",title:"Atlas Taylor EPUB",labels:[],
      foundBy:[{via:"feed",entry:"1",endpoint:"test",transport:"rss",firstSeenAt:at}]}],
  });
  const input: Input = {
    id:"arrival",at,event:{kind:"batch",input:{key,listings:[
      {id:"offer",source:{source:"test",externalId:"offer",revision:"1"}},
    ]},reading},
  };
  const state: Slice = {
    ...emptySlice([{scope:"catalog",id:work,revision:catalog.revision}]),
    catalog:{work,revision:catalog.revision,items:catalog.items,fields,queries:[]},
    policy:defaultPolicy(catalog,registration),claims:[{item,owners:[]}],
    demands:[{id:"test",item,actor:"test",source:"library",purpose:"library",state:"wanted",generation:1}],
  };
  const decision=step(state,input);
  expect(decision.changes).toContainEqual({item,kind:"assign",reason:"initial",key});
  const record = (project:(commit:Commit)=>unknown,eventId=input.id) =>
    decide(db,state,{...input,id:eventId},(_d,_s,commit)=>project(commit),{sourceJobId:source.id,target:String(id)});
  const apply = (commit:Commit) => projectAssignments(db, repo.jobs, "ebook", id, [{item,request:id}], commit);
  const counts = () => [db.query("SELECT id FROM engine_trace").all().length,
    db.query("SELECT id FROM lifecycle_acquisitions").all().length];
  return {record,apply,counts};
}

test("a discovery receipt authorizes only the recorded change once within its synchronous transaction", () => {
  using db = openDatabase(":memory:");
  const {record,apply,counts}=application(db);
  expect(()=>record(apply)).toThrow("Unfenced");
  let escaped:Commit;
  db.transaction(()=>record(commit=>{
    escaped=commit;
    expect(()=>apply({...commit})).toThrow("Stale");
    const owners = apply(commit);
    expect(()=>apply(commit)).toThrow("Stale");
    expect(owners).toHaveLength(1);
  }))();
  expect(()=>db.transaction(()=>apply(escaped))()).toThrow("Stale");
  expect(counts()).toEqual([2,1]);
});

test("a lost reservation rolls back both the decision and its grant, even before the next microtask", () => {
  using db = openDatabase(":memory:");
  const {record,apply,counts}=application(db);
  let escaped:Commit;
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
  expect(counts()).toEqual([2,1]);
  db.transaction(()=>record(()=>{throw Error("Reapplied duplicate observation");}))();
  // An owner was opened after this input. Reusing the old snapshot must
  // fail instead of redirecting the command to an unapproved existing acquisition.
  expect(()=>db.transaction(()=>record(apply,"late"))()).toThrow("Changed feed owner");
  expect(counts()).toEqual([2,1]);
});

test("changing a nested admission reason invalidates the saved authorization", () => {
  using db = openDatabase(":memory:");
  const {record,apply,counts}=application(db);
  expect(()=>db.transaction(()=>record(commit=>{
    Object.assign(commit.decision.changes.find(c=>c.kind==="assign")!,{reason:"upgrade"});
    apply(commit);
  }))()).toThrow("Stale");
  expect(counts()).toEqual([0,0]);
});

test("an eligible copy satisfies ordinary demand while recovery and approved replacements can still proceed", () => {
  const profile = { tiers:[], prefer:[], exclude:[], require:[[["format","suitable"]]] } as const;
  const members = [
    {id:"ready",active:"one",playback:{profile,terms:[["format","suitable"]]}},
    {id:"mismatch",active:"two",playback:{profile,terms:[["format","different"]]}},
    {id:"unknown",active:"three",playback:{profile,terms:[]}},
    {id:"unproven",active:"four",playback:null},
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
  const repo = testStores(traceFixture(db));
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
  const owner = existing.primary!.acquisition.id;
  const second = viewer("second",3);
  const at = new Date().toISOString();
  repo.releaseInbox.ensureFeed("catalog","test","tv",at);
  const ids = repo.releaseInbox.ingest("catalog",[1,2,3].map(index => ({
    title:"Orchard S01E0"+index+" 1080p", mediaType:"tv" as const, provider:"test", sizeBytes:100,
    url:"https://index.invalid/"+index, guid:String(index), infoHash:null, seeders:1, leechers:0, raw:{},
  })),at);
  const source = repo.jobs.schedule({type:"tv_feed_match",payload:{releaseIds:ids}});
  const route = db.transaction(()=>routeFeed(db,repo.jobs,registrationFor,source.id,ids));
  expect(route()).toBe(false);
  const acquisitions = () => db.query<{id:string},[]>("SELECT id FROM lifecycle_acquisitions ORDER BY id").all();
  expect(acquisitions()).toHaveLength(2);
  const other = acquisitions().find(j => j.id !== owner)!.id;
  const reservations = () => db.query(`SELECT item_id,acquisition_id FROM lifecycle_acquisition_items
    WHERE reserved=1 ORDER BY item_id`).values();
  const expected = second.episodeIds.map((id,i) => ["tv:"+second.targetId+":"+id,i===2?other:owner]);
  expect(reservations()).toEqual(expected);
  expect(db.query(`SELECT CASE WHEN c.value->>'$.owner' IS NOT NULL THEN 'deliver' ELSE 'open' END
    FROM engine_trace e,json_each(e.decision,'$.changes') c
    WHERE c.value->>'$.kind'='assign' ORDER BY c.value->>'$.item'`).values()).toEqual([["deliver"],["deliver"],["open"]]);
  expect(route()).toBe(false);
  expect(reservations()).toEqual(expected);
  expect(acquisitions()).toHaveLength(2);
  expect(db.query("SELECT acquisition_id,count(*) FROM lifecycle_engine_deliveries GROUP BY acquisition_id ORDER BY acquisition_id").values())
    .toEqual([[owner,3],[other,3]]);
});

test("independently approved episodes can span seasons while an explicit upgrade holds its full roster", () => {
  function reserve(independent:boolean) {
    using db = openDatabase(":memory:");
    const repo = testStores(traceFixture(db));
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

test("late requests recover original page neighbors without displacing exact references", () => {
  using db=openDatabase(":memory:");
  const repo=testStores(traceFixture(db));
  const at="2026-01-01T00:00:00.000Z";
  repo.releaseInbox.ensureFeed("late","test","ebook",at);
  const row=(guid:string,title:string,mediaType:"ebook"|"tv"="ebook")=>({
    title,mediaType,provider:"test",sizeBytes:100,url:"https://index.invalid/"+guid,
    guid,infoHash:null,seeders:1,leechers:0,raw:{},
  });
  const ingest=db.transaction((rows:ReturnType<typeof row>[],time=at)=>{
    const ids=repo.releaseInbox.ingest("late",rows,time);
    acceptFeed(db,repo.jobs,"late","ebook",ids);
    return ids;
  });
  const book=row("one","Atlas Taylor EPUB");
  const ids=ingest([book,row("two","Part 2"),row("three","Show S01E01","tv")]);
  const pages=()=>db.query("SELECT event_id,at,source_job_id,decision FROM engine_trace WHERE event->>'$.kind'='arrived'").values();
  const pending=pages();
  expect(pending).toHaveLength(1);
  expect(pending[0]![3]).toBeNull();
  const later="2026-01-01T00:10:00.000Z";
  const accepted=arrival(db,ids).input;
  expect(ingest([{...book,provider:"renamed",url:"https://index.invalid/renewed"}],later)).toEqual([]);
  expect(()=>ingest([{...book,mediaType:"tv",url:"https://index.invalid/wrong"}],later)).toThrow("Changed retained feed identity");
  expect(arrival(db,ids).input).toEqual(accepted);
  expect(pages()).toEqual(pending);
  const route=db.transaction((ids:number[])=>{
    const source=Number(pages().at(-1)![2]);
    expect(routeFeed(db,repo.jobs,registrationFor,source,ids)).toBe(false);
  });
  route(ids);
  expect(pages()[0]!.slice(0,3)).toEqual(pending[0]!.slice(0,3));
  expect(pages()[0]![3]).not.toBeNull();
  const changed=ingest([{...book,title:"A Different Work"}],later);
  expect(changed).toHaveLength(1);
  expect(changed[0]).not.toBe(ids[0]);
  route(changed);
  const id=repo.catalog.createBook({title:"Atlas",author:"Taylor"}).id;
  const {catalog}=projectCatalog(db,"book:"+id,"ebook",["ebook:"+id]);
  const found=(limit:number)=>retainedFeed(db,catalog,"ebook",limit);
  expect(found(1).map(o=>o.inboxId)).toEqual([ids[0]!]);
  expect(found(10).map(o=>o.inboxId)).toEqual(ids.slice(0,2));
  expect(found(10)[0]!.url).toBe("https://index.invalid/renewed");
});

test("movie catalog keeps shared aliases and invalidates readings only on relevant ambiguity", () => {
  using db=openDatabase(":memory:");
  const repo=testStores(traceFixture(db));
  const film=repo.movies.upsertMovie({...fixtureMovie,title:"Café Noir",originalTitle:"Black Coffee",year:2020});
  const project=()=>projectCatalog(db,"movie:"+film.id,"movie",["movie:1"]).catalog;
  const first=project();
  expect(first.groups[0].names).toEqual(["Café Noir","Black Coffee"]);
  expect(first.groups[0].ambiguousNames).toBeUndefined();
  const other={...fixtureMovie,tmdbId:102,title:"A Different Work",originalTitle:"CAFE.Noir"};
  repo.movies.upsertMovie({...other,year:1988});
  expect(project().revision).toBe(first.revision);
  repo.movies.upsertMovie({...other,year:2020});
  const shared=project();
  expect(shared.groups[0].ambiguousNames).toEqual(["Café Noir"]);
  expect(shared.groups[0].names).toEqual(first.groups[0].names);
  expect(shared.revision).not.toBe(first.revision);
  repo.movies.upsertMovie({...other,year:null,title:"Black-Coffee"});
  expect(project().groups[0].ambiguousNames).toEqual(["Café Noir","Black Coffee"]);
  repo.movies.upsertMovie({...other,year:1988});
  expect(project().revision).toBe(first.revision);
  repo.movies.upsertMovie({...film,year:null});
  expect(project().groups[0].ambiguousNames).toEqual(["Café Noir"]);
});
