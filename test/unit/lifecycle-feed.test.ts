import { restore } from "../../src/runtime/lifecycle-replay";
import { expect, test } from "bun:test";
import { apply, step } from "@podible/engine/step";
import type { Decision, Event, Intent, Receipt, Slice } from "@podible/engine/values/engine";
import { execute, feedObservation } from "../../src/worker/lifecycle/effects";
import { requestChange, type Discovery } from "../../src/runtime/lifecycle-session";
import { at, later, model, setup, offer, boundary, journal } from "../fixtures/lifecycle-feed";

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
  expect(j.entries.flatMap(e=>JSON.parse(e.decision!).effects).filter(i=>i.action.kind==="search")).toEqual([fallback]);
  expect(restore("1:0",JSON.parse(JSON.stringify(j.entries))).state).toEqual(state);
});

test("rotating a download URL preserves source revision, search context and each distinct delivery",async()=>{
  const j=journal(), original=offer(7);
  j.append({kind:"requested",demand:setup.demands[0]!},setup);
  const search=j.decide().effects[0]!;
  const observation=await execute(search.action,j.session(),{...boundary,io:{...boundary.io,search:async()=>({offers:[original]})}});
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
  expect(j.entries.flatMap(e=>JSON.parse(e.decision!).effects).filter(i=>i.action.kind==="search")).toEqual([search]);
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
  const wake = decision.wakes[0]!;
  expect(wake.why).toBe("capacity");
  const prior = j.session().state;
  expect(prior.fileLists[0]!.members[0].bytes).toBe(3);
  expect(prior.intents.some(i=>i.action.kind==="add")).toBe(false);
  j.append({kind:"due",wake},undefined,undefined,wake.at);
  const measure = j.decide().effects[0]!;
  expect(measure.action).toEqual({kind:"measure",device:boundary.io.root});
  expect(() => step(j.session().state,{id:"wrong",at:wake.at,event:{kind:"receipt",receipt:{
    intent:measure.id,at:wake.at,result:{kind:"measured",resource:{...facts.devices[0]!,device:"other"}},
  }}})).toThrow("Receipt does not match");
  expect((await j.reply(wake.at)).effects[0]?.action.kind).toBe("read-files");
  expect((await j.reply(wake.at)).effects[0]?.action).toMatchObject({kind:"add",release:candidate.key});
  const after=j.session().state;
  expect(after.acquisitions[0]?.remaining).toEqual(prior.acquisitions[0]!.remaining);
  expect(after.attempts.map(a=>a.id)).toEqual(prior.attempts.map(a=>a.id));
  expect(after.wakes).toEqual([]);
});

test("space waits keep the budget and let a smaller feed release through immediately",async()=>{
  const j=journal();
  const large={...offer(40),sizeBytes:Number.MAX_SAFE_INTEGER};
  await j.observe([large]);
  const wait=await j.reply();
  expect(wait.wakes[0]?.why).toBe("capacity");
  expect(j.session().state.attempts).toEqual([]);
  const budget=j.session().state.acquisitions[0]!.remaining;
  const wake=wait.wakes[0]!;
  await j.observe([offer(42,false)],later);
  expect((await j.reply(later)).wakes).toEqual([wake]);
  j.append({kind:"due",wake},undefined,undefined,wake.at);
  expect(j.decide().effects[0]?.action.kind).toBe("measure");
  const again=await j.reply(wake.at);
  expect(again.wakes[0]?.why).toBe("capacity");
  expect(again.wakes[0]!.at>wake.at).toBe(true);
  expect(j.session().state.acquisitions[0]!.remaining).toEqual(budget);
  expect(j.session().state.attempts).toEqual([]);
  const fits=offer(41);
  await j.observe([fits],wake.at);
  const ready=await j.reply(wake.at);
  expect(ready.effects[0]?.action).toMatchObject({kind:"get-file-list",release:fits.key});
  expect(j.session().state.wakes).toEqual([]);
  expect(j.session().state.intents.some(i=>i.action.kind==="search")).toBe(false);
});

test("a parked request accepts an additional viewer on a retry but never a changed grant", () => {
  const j = journal();
  const first = setup.demands[0]!;
  const second = {...first, id:"second", actor:"second"};
  j.append({kind:"requested", demand:first}, setup);
  const search = j.decide().effects[0]!;
  if (search.action.kind !== "search") throw Error("Expected initial search");
  expect(() => requestChange(j.session(), [first, second])).toThrow("Request changed before effect");
  const {endpoint, query, items} = search.action;
  j.append({kind:"receipt", receipt:{intent:search.id, at, result:{
    kind:"discovery", search:{endpoint,query,items,status:"empty"}, batches:[],
  }}}, {offers:[],listings:[],admissions:[],devices:[]});
  const wake = j.decide().wakes[0]!;
  const parked = j.session();
  for (const changed of [
    [], [second], [{...first, generation:2}], [{...first, actor:"substitute"}],
    [first, {...second,item:"other"}], [first, {...second,pin:{kind:"release",id:"pinned"} as const}],
  ]) expect(() => requestChange(parked,changed)).toThrow("Request changed before effect");
  const update = requestChange(parked, [first, second]);
  j.append({kind:"due", wake}, update, undefined, wake.at);
  expect(j.decide().effects[0]!.action.kind).toBe("search");
  const resumed = restore("1:0", j.entries.slice(-1), parked);
  expect(resumed.state.demands).toEqual([first, second]);
  expect(resumed.state).toEqual(j.session().state);
});

test.each(["usable","unrelated"])("a partial indexer outage preserves the first retry without holding %s releases",async kind=>{
  const usable=kind==="usable";
  const retryAt="2026-01-01T00:01:00.000Z";
  const j=journal({...boundary,io:{...boundary.io,search:async()=>({
    offers:[usable ? offer(1) : {...offer(2),title:"Unrelated S02E15 720p"}],
    deferred:[{provider:"B",retryAt:"2026-01-01T00:09:00.000Z"},{provider:"C",retryAt}],
  })}});
  j.append({kind:"requested",demand:setup.demands[0]!},setup);
  expect(j.decide().effects[0]?.action.kind).toBe("search");
  expect((await j.reply()).effects[0]?.action.kind).toBe("read-listings");
  const next=await j.reply();
  expect(j.session().state.searches[0]).toMatchObject({status:"answered",retryAt});
  if (usable) {
    expect(next.effects[0]?.action.kind).toBe("get-file-list");
    return;
  }
  const wake=j.session().state.wakes.find(w=>w.why==="retry")!;
  expect(wake).toMatchObject({at:retryAt});
  j.append({kind:"due",wake,signal:"retry"},undefined,undefined,later);
  expect(j.decide().effects).toEqual([]);
  j.append({kind:"due",wake},undefined,undefined,retryAt);
  expect(j.decide().effects[0]?.action.kind).toBe("search");
});
