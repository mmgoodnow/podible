import { expect, test } from "bun:test";
import { join } from "node:path";
import { apply, step } from "@podible/engine/step";
import type { Decision, Event, Intent, Receipt, Slice } from "@podible/engine/values/engine";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { execute, feedObservation } from "../../src/worker/lifecycle/effects";
import { registrationFor } from "../../src/worker/lifecycle/readers";
import { restore, type Discovery, type FeedOffer, type Setup } from "../../src/worker/lifecycle/session";
import { bookTorrentMetainfo } from "../mocks/book-torrent";

const at = "2026-01-01T00:00:01.000Z";
const later = "2026-01-01T00:00:03.000Z";
const source = { provider: "catalog", revision: "1" };
const model = { model: "recorded", prompt: "1", schema: "1" };
const tv = registrationFor("tv");
const setup: Setup = {
  catalog: {
    work: "orchard", revision: "1",
    groups: [{ id: "title", names: ["Orchard"], subjects: ["ep"], scope: "work", source, properties: [] }],
    subjects: [{ id: "ep", titles: [], properties: [] }],
    items: [{ id: "item", subject: "ep", format: "tv", identity: [] }],
    numbers: [{ id: "episodes", group: "title", source, scheme: "aired", rows: [{ label: "S01E01", subject: "ep" }] }],
    searches: [{ id: "query", group: "title", subjects: ["ep"], text: "Orchard" }],
  },
  fields: tv.fields, reader: tv.readerVersion, schema: tv.schema, active: [],
  demands: [{ id: "d", item: "item", purpose: "library", actor: "viewer", state: "wanted", generation: 1, source: "direct" }],
  policy: { revision: "1", profiles: [{ item: "item", profile: tv.defaults.default }], sequenceRules: [],
    assistance: { mode: "batch", model, limit: 1 }, maxAttempts: 2, maxInspections: 2,
    maxBatch: 3, maxPlans: 8, maxWaitMs: 5000, retryIntervalMs: 30*60*1000 },
};
function offer(n: number, clear = true, provider = "A"): FeedOffer {
  const title = clear ? "Orchard S01E01 1080p" : "Orchard Extra";
  return { ...releaseOfferFromResult({ provider, guid: "entry-"+n, title, mediaType: "tv", raw: {},
    url: "https://tracker.invalid/"+n, sizeBytes: 3, seeders: 2, infoHash: null, leechers: 0 }),
    via: "rss", endpoint: "endpoint-"+provider, inboxId:n, firstSeenAt: at };
}
function unexpected(): never { throw Error("Unscheduled client or provider action"); }
const boundary: Parameters<typeof execute>[2] = {
  io: {
    client: { id: "fixture", inspect: unexpected, ensureAdded: unexpected, resume: unexpected },
    root: join(process.cwd(), "tmp"), rootId:"tv", search: unexpected,
    metainfo: async o => bookTorrentMetainfo(o.title+".mkv",Buffer.from("abc")),
  },
  minimumFree: 0, check() {}, blocked: ()=>false, publish: unexpected,
};

type Entry = Parameters<typeof restore>[1][number];
function journal() {
  const entries: Entry[] = [];
  const session = ()=>restore("1:0",entries);
  const append = (event: Event, facts?: object, metainfo?: Uint8Array, time=at)=>{
    entries.push({ event_id:"fixture:"+entries.length, turn:entries.length, at:time, event:JSON.stringify(event),
      facts:facts ? JSON.stringify(facts) : null, metainfo:metainfo ?? null, decision:null });
  };
  function decide(): Decision {
    const { state, input } = session();
    const decision = step(state,input);
    entries.at(-1)!.decision = JSON.stringify(decision);
    return decision;
  }
  async function observe(rows: FeedOffer[], time=at) {
    const {event,facts}=await feedObservation(rows,setup,entries.length ? session().discovery : undefined,boundary);
    append(event,entries.length ? facts : {...setup,feed:facts},undefined,time);
    return decide();
  }
  async function reply(time=at) {
    const current = session(), intent = current.last!.effects[0]!;
    const { result, facts, metainfo } = await execute(intent.action,current,boundary);
    append({kind:"receipt",receipt:{intent:intent.id,at:time,result}},facts,metainfo,time);
    return decide();
  }
  return { session, append, observe, decide, reply, entries };
}

test("a feed batch reaches a verified add at the receipt timestamp while search and optional assistance remain open",async()=>{
  const j=journal();
  j.append({kind:"requested",demand:setup.demands[0]!},setup);
  const search=j.decide().effects[0]!;
  expect(search.action.kind).toBe("search");
  const clear=offer(2), uncertain=offer(1,false);
  const { event, facts } = await feedObservation([uncertain,clear],setup,undefined,boundary);
  j.append(event,facts);
  const current=j.session();
  const assist:Intent={id:"open-assistance", guards:current.state.guards, action:{kind:"assist",key:event.input.key,model}};
  let state:Slice={...current.state,intents:[...current.state.intents,assist]};
  let input:Event=event;
  const ordered:string[]=[];
  for(let i=0;i<5;i++) {
    const decision: Decision = step(state,{id:"live-"+i,at,event:input});
    state=apply(state,decision);
    const intent=decision.effects[0]!;
    ordered.push(intent.action.kind);
    if(intent.action.kind==="add") {
      expect(intent.action.release).toBe(clear.key);
      break;
    }
    const response=await execute(intent.action,{...current,state},boundary);
    if(response.metainfo)current.descriptors.set(clear.key,response.metainfo);
    if(response.result.kind==="listings-read") {
      expect(response.result.value.results[0].unresolved).toHaveLength(1);
      expect(response.result.value.results[1]!.prospects).toHaveLength(1);
    }
    input={kind:"receipt",receipt:{intent:intent.id,at,result:response.result}};
  }
  expect(ordered).toEqual(["read-listings","get-file-list","read-files","add"]);
  expect(state.receipts.some(r=>r.intent===search.id || r.intent===assist.id)).toBe(false);
  const hints:Receipt={intent:assist.id,at:later,result:{kind:"hints",input:event.input.key,model,reply:"late"}};
  const late=step(state,{id:"late",at:later,event:{kind:"receipt",receipt:hints}});
  expect(late.effects).toEqual([]);
  expect(late.changes).toEqual([{kind:"record-receipt",receipt:hints}]);
});

test("a waiting acquisition reads its neighbors immediately and ambiguous arrivals do not postpone a scheduled search",async()=>{
  const j=journal();
  const first=await j.observe([offer(1,false)]);
  expect(first.effects[0]!.action.kind).toBe("read-listings");
  const fallback=(await j.reply()).effects[0]!;
  if (fallback.action.kind!=="search") throw Error("Missing fallback search after ambiguous evidence");
  const {endpoint,query,items}=fallback.action;
  j.append({kind:"receipt",receipt:{intent:fallback.id,at,result:{
    kind:"discovery",search:{endpoint,query,items,status:"empty"},batches:[],
  }}},{offers:[],listings:[],admissions:[],devices:[]});
  const idle=j.decide();
  expect(idle.effects).toEqual([]);
  expect(idle.wakes[0]!.at).toBe("2026-01-01T00:30:01.000Z");
  const owner=j.session().state.acquisitions[0]!.id;
  await j.observe([offer(2,false)],later);
  const idleAgain=await j.reply(later);
  expect(idleAgain.wakes).toEqual(idle.wakes);
  const clear=offer(3);
  const arrival=await j.observe([clear],later);
  expect(arrival.effects[0]!.action.kind).toBe("read-listings");
  const fresh=j.session().state.batches.at(-1)!;
  expect(fresh.listings.map(l=>l.id)).toEqual([offer(1,false).key,offer(2,false).key,clear.key]);
  expect((await j.reply(later)).effects[0]!.action).toMatchObject({kind:"get-file-list",release:clear.key});
  expect((await j.reply(later)).effects[0]!.action.kind).toBe("read-files");
  expect((await j.reply(later)).effects[0]!.action.kind).toBe("add");
  const state=j.session().state;
  expect(state.acquisitions.map(a=>a.id)).toEqual([owner]);
  expect(state.wakes).toEqual([]);
  expect(state.intents.filter(i=>i.action.kind==="search")).toEqual([fallback]);
  expect(restore("1:0",JSON.parse(JSON.stringify(j.entries))).state).toEqual(state);
});

test("rotating a download URL preserves source revision, search context and each distinct delivery",async()=>{
  const j=journal(), original=offer(7);
  j.append({kind:"requested",demand:setup.demands[0]!},setup);
  const search=j.decide().effects[0]!;
  const observation=await execute(search.action,j.session(),{...boundary,io:{...boundary.io,search:async()=>[original]}});
  const prior=observation.facts!;
  if (!("listings" in prior)) throw Error("No search evidence");
  const rotated={...original,via:"push" as const,url:"https://tracker.invalid/new",inboxId:11};
  const rss={...original,firstSeenAt:later,inboxId:12};
  const {facts,event}=await feedObservation([rotated,rss],setup,prior,boundary);
  expect(facts.inboxIds).toEqual([11,12]);
  expect(facts.offers).toHaveLength(1);
  expect(event.input.listings).toHaveLength(1);
  expect(facts.listings[0]!.revision).toBe(prior.listings[0]!.revision);
  expect(facts.listings[0]!.foundBy).toEqual([
    {via:"search",endpoint:"A",query:"query",text:"Orchard"},
    {via:"feed",transport:"push",endpoint:"endpoint-A",entry:"11",firstSeenAt:at},
    {via:"feed",transport:"rss",endpoint:"endpoint-A",entry:"12",firstSeenAt:later},
  ]);
  const again=await feedObservation([rotated,rss],setup,facts,boundary);
  expect(again.event).toEqual(event);
  expect(prior.listings[0]!.foundBy).toHaveLength(1);
  const other=await feedObservation([offer(7,true,"B")],setup,facts,boundary);
  expect(other.event.input.listings.map(l=>l.source.source)).toEqual(["A","B"]);
  await expect(feedObservation([{...rss,sizeBytes:4}],setup,facts,boundary)).rejects.toThrow("Changed release");
});

test("new context respects the batch bound and an older approval cannot authorize a changed revision",async()=>{
  const initial=await feedObservation([offer(1,false),offer(2,false),offer(3,false)],setup,undefined,boundary);
  const fresh=await feedObservation([offer(4)],setup,initial.facts,boundary);
  expect(fresh.event.input.listings.map(l=>l.id)).toEqual([offer(2,false).key,offer(3,false).key,offer(4).key]);
  const stale:Discovery = {...fresh.facts,admissions:fresh.facts.admissions.map(a=>({...a,revision:"stale"}))};
  const j=journal();
  j.append(fresh.event,{...setup,feed:stale});
  j.decide();
  expect((await j.reply()).effects.map(e=>e.action.kind)).toEqual(["search"]);
  expect(j.session().state.attempts).toEqual([]);
  await expect(feedObservation([offer(1),offer(2),offer(3),offer(4)],setup,undefined,boundary)).rejects.toThrow("batch size");
});

test("a search superseded by a feed receipt uses the observed batch and never starts another search",async()=>{
  const j=journal();
  j.append({kind:"requested",demand:setup.demands[0]!},setup);
  const search=j.decide().effects[0]!;
  if(search.action.kind!=="search") throw Error("Missing original search");
  const {endpoint,query,items}=search.action;
  const candidate=offer(14);
  const {event,facts}=await feedObservation([candidate],setup,j.session().discovery,boundary);
  j.append({kind:"receipt",receipt:{intent:search.id,at,result:{kind:"discovery",
    search:{endpoint,query,items,status:"waiting"},batches:[event.input]}}},facts);
  expect(j.decide().effects[0]!.action.kind).toBe("read-listings");
  expect((await j.reply()).effects[0]!.action).toMatchObject({kind:"get-file-list",release:candidate.key});
  await j.reply();
  expect((await j.reply()).effects[0]!.action.kind).toBe("add");
  expect(j.session().state.intents.filter(i=>i.action.kind==="search")).toHaveLength(1);
});

test("a conflicting file list behind the renewed URL is recorded and never gets an add",async()=>{
  const j=journal();
  const candidate={...offer(22),infoHash:"1".repeat(40)};
  await j.observe([candidate,{...candidate,inboxId:23,url:"https://tracker.invalid/renewed"}]);
  const selected=(await j.reply()).effects[0]!.action;
  if(selected.kind!=="get-file-list") throw Error("Missing inspection");
  const rejected=await j.reply();
  expect(rejected.effects).toEqual([]);
  expect(rejected.reasons.some(r=>r.reason==="conflict")).toBe(true);
  expect(rejected.wakes[0]!.why).toBe("retry");
  expect(j.session().descriptors.size).toBe(0);
  expect(j.session().state.attempts[0]!.phase).toBe("rejected");
  const {rejected:record}=JSON.parse(j.entries.at(-1)!.facts!);
  expect(record).toMatchObject({release:candidate.key,revision:selected.revision,expected:candidate.infoHash});
  expect(record.observed).not.toBe(record.expected);
  await j.observe([{...candidate,inboxId:24}],later);
  expect((await j.reply(later)).effects).toEqual([]);
  expect(j.session().state.intents.some(i=>i.action.kind==="add")).toBe(false);
});

test("unknown announced size permits a file list while actual capacity still gates the add",async()=>{
  const j=journal(),candidate={...offer(33),sizeBytes:null};
  const {event,facts}=await feedObservation([candidate],setup,undefined,boundary);
  facts.devices[0]!.availableBytes=2;
  j.append(event,{...setup,feed:facts});
  j.decide();
  expect((await j.reply()).effects[0]!.action.kind).toBe("get-file-list");
  const decision=await j.reply();
  expect(decision.effects).toEqual([]);
  expect(decision.wakes[0]!.why).toBe("retry");
  expect(j.session().state.fileLists[0]!.members[0].bytes).toBe(3);
  expect(j.session().state.intents.some(i=>i.action.kind==="add")).toBe(false);
});
