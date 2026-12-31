import { expect, test } from "bun:test";
import { apply, step } from "@podible/engine/step";
import type { Action, Event, Receipt, Slice, Transfer, Version } from "@podible/engine/values/engine";
import type { BatchKey, FileKey, ListingReading, Profile, Terms } from "@podible/engine/values/evidence";

const at = "2026-04-01T00:00:00.000Z";
const items = ["one", "two"] as const;
const batch: BatchKey = { kind: "listings", work: "work", catalog: "c", format: "arbitrary",
  batch: "batch", revision: "r", reader: "r", schema: "s" };
const quality = (id: string): Terms => [["quality", id]];
const profile: Profile = { tiers: [quality("A"), quality("B")], prefer: [], exclude: [] };
const search = { endpoint: "source", query: "q", items, status: "due" } as const;
const placement = { client: "client", device: "drive", target: "target", root: "root" };
const listings = ["A", "B"].map(id => ({ id, source: { source: "source", externalId: id, revision: "1" }, bytes: 2 }));
const members = [{ index: 0, bytes: 1 }, { index: 1, bytes: 1 }] as const;
const bindings = [{ index: 0, file: "file0", revision: "v" }, { index: 1, file: "file1", revision: "v" }] as const;
const receiving: Transfer = {
  id: "transfer", release: "A", placement, authority: "managed", protection: "isolated-writes",
  bindings, state: "receiving", members: [], obligation: "open", seededSeconds: 0,
};
const transfer: Transfer = { ...receiving, state: "seeding", members: members.map(m => ({ index: m.index, complete: true })) };
const key = (stage: FileKey["stage"]) => ({ ...batch, kind: "files" as const, release: "A", revision: stage, stage });
function description(item: string, id: string) {
  return { id: item + id, item, quality: quality(id), edition: [], observed: [],
    cites: [{ kind: "label", listing: id, field: "quality" }] } as const;
}
function row(listing: string): ListingReading["results"][number] {
  return { listing, leads: [], conflicts: [], unresolved: [],
    prospects: items.map(item => ({ ...description(item, listing),
      coverage: { kind: "whole", content: "advertised" } })) };
}
const reading: ListingReading = {
  key: { input: batch, assistance: { kind: "off" } }, results: [row("A"), row("B")],
};
function initial(): Slice {
  return {
    guards: [{ scope: "catalog", id: "work", revision: "c" }],
    catalog: { work: "work", revision: "c", fields: [], queries: [],
      items: items.map(id => ({ id, format: "arbitrary", identity: [] })) },
    policy: { revision: "p", profiles: items.map(item => ({ item, profile })), sequenceRules: [],
      assistance: { mode: "off" }, maxAttempts: 2, maxInspections: 2, maxPlans: 10, maxBatch: 5, maxWaitMs: 5000 },
    demands: items.map(item => ({ item, id: "d" + item, actor: "u", state: "wanted", generation: 1,
      purpose: "library", source: "direct" })),
    searches: [search], devices: [{ device: "drive", online: true, availableBytes: 3, reservedBytes: 0 }],
    admissions: listings.map(({ id }) => ({ release: id, revision: "1", placement, approval: "granted" })),
    batches: [], fileLists: [], readings: [], extents: [], acquisitions: [], attempts: [], transfers: [],
    files: [], inspections: [], versions: [], publications: [], defects: [], notices: [], ownership: [],
    intents: [], receipts: [], wakes: [],
  };
}
let sequence = 0;
function next(s: Slice, event: Event, expected?: Action["kind"], time = at) {
  const before = structuredClone(s);
  const input = { id: "event" + sequence++, at: time, event };
  const decision = step(s, input);
  expect(decision.effects.map(e => e.action.kind)).toEqual(expected ? [expected] : []);
  expect(step(before, input)).toEqual(decision);
  const result = apply(s, decision);
  expect(s).toEqual(before);
  return result;
}
function reply(s: Slice, result: Receipt["result"], expected?: Action["kind"]) {
  return next(s, { kind: "receipt", receipt: { intent: s.intents.at(-1)!.id, at, result } }, expected);
}
function found(s = initial()) {
  const requested = next(s, { kind: "requested", demand: s.demands[0] }, "search");
  return reply(requested, { kind: "discovery", search: { ...search, status: "answered" }, batches: [
    { key: batch, listings: [listings[0], listings[1]] },
  ] }, "read-listings");
}
function declared(source = found()) {
  const s = reply(source, { kind: "listings-read", value: reading }, "get-file-list");
  return reply(s, { kind: "file-list", input: { key: key("declared"), members } }, "read-files");
}
function files(stage: FileKey["stage"]): Receipt["result"] {
  return { kind: "files-read", value: {
    key: { input: key(stage), assistance: { kind: "off" } }, conflicts: [], unresolved: [],
    bundles: items.map((item, index) => ({ ...description(item, "A"),
      coverage: { kind: "whole", content: [{ index, role: "primary" }] } })),
  } };
}
function inspected(s: Slice) {
  const input = { ...key("observed"), stage: "observed" as const };
  return reply(s, { kind: "inspected", input: { key: input, members },
    inspection: { id: "check", transfer: transfer.id, bindings, checkedAt: at, input },
    files: [{ id: "file0", revision: "v", pathRef: "file0", device: "drive", bytes: 1 },
      { id: "file1", revision: "v", pathRef: "file1", device: "drive", bytes: 1 }],
  }, "read-files");
}
function proof(s: Slice): Receipt["result"] {
  const action = s.intents.at(-1)!.action;
  if (action.kind !== "publish") throw Error("Missing publication");
  return { kind: "publication", value: { id: "p" + action.version, destination: action.destination,
    version: action.version, bindings: action.bindings, result: { kind: "ready", proof: "proof" + action.version, at } } };
}

test("the same saved prospects choose a different release after policy reversal, never a denied one", () => {
  const source = found();
  const replay = (state: Slice) => reply(state, { kind: "listings-read", value: reading }, "get-file-list").intents.at(-1)!.action;
  expect(replay(source)).toMatchObject({ release: "A" });
  const reversed = structuredClone(source);
  reversed.policy.profiles = items.map(item => ({ item, profile: { ...profile, tiers: [...profile.tiers].reverse() } }));
  expect(replay(reversed)).toMatchObject({ release: "B" });
  reversed.admissions[1].approval = "denied";
  expect(replay(reversed)).toMatchObject({ release: "A" });
});

function localState() {
  const granted=reply(declared(),files("declared"),"add");
  const checked=reply(granted,{kind:"transfer",value:transfer},"inspect");
  const staged=reply(inspected(checked),files("observed"),"publish");
  const state=initial();
  state.catalog.items=state.catalog.items.map(i=>({...i,subject:i.id}));
  const local=staged.versions.map(v=>({subject:v.item,publication:"proof",revision:"lease:"+v.item,
    blocked:false,files:staged.files,inspections:staged.inspections.map(i=>({...i,expected:key("declared")})),
    version:{...v,item:"source:"+v.item,status:"active" as const}}));
  return {...state,local};
}

test("verified local playback satisfies another policy only for the same subject with every requirement proved",()=>{
  const state=localState();
  state.demands=[state.demands[0]!];
  state.local=[state.local[0]!];
  const event={kind:"requested",demand:state.demands[0]!} as const;
  const selected=next(state,event,"publish");
  expect(selected.versions[0]).toMatchObject({item:"one",status:"private",
    reusedFrom:{item:"source:one",revision:"lease:one"}});
  for (const change of [{subject:"other"},{blocked:true},{files:[]},{inspections:[]}]) {
    next({...state,local:[{...state.local[0]!,...change}]},event,"search");
  }
  const unresolved=structuredClone(state);
  unresolved.policy.profiles=[{item:"one",profile:{...profile,require:[[["language","en"]]]}}];
  next(unresolved,event,"search");
  const fixed={...state.demands[0]!,pin:{kind:"release" as const,id:"B"}};
  const refused=next({...state,demands:[fixed]}, {kind:"requested",demand:fixed});
  expect(refused.versions).toEqual([]);
  expect(refused.acquisitions[0]?.phase).toBe("exhausted");
});

test("reviewed backups can hand off only the unspent budget, never repeat the search", () => {
  const empty = files("declared");
  if (empty.kind !== "files-read") throw Error();
  const fallback = reply(declared(), { ...empty, value: { ...empty.value, bundles: [] } }, "get-file-list");
  expect(fallback.intents.at(-1)?.action).toMatchObject({ release: "B" });
  expect(fallback.searches.map(r=>r.status)).toEqual(["answered"]);
  expect(fallback.intents).toHaveLength(1);
  const limited = initial();
  limited.policy.maxInspections = 1;
  const stopped = reply(declared(found(limited)), { ...empty, value: { ...empty.value, bundles: [] } });
  expect(stopped.intents).toEqual([]);
  expect(stopped.fileLists.map(f=>f.key.release)).toEqual(["A"]);
  expect(stopped.searches.map(r=>r.status)).toEqual(["answered"]);
});

test("a completion hint advances only its exact pending transfer poll", () => {
  const added = reply(declared(), files("declared"), "add");
  const pending = reply(added, {kind:"transfer",value:receiving});
  const wake = pending.wakes[0]!;
  expect(wake.at > at).toBe(true);
  expect(next(pending,{kind:"due",wake})).toEqual(pending);
  expect(next(pending,{kind:"due",wake:{...wake,subject:"other"},signal:"transfer"})).toEqual(pending);
  const retry = {...wake,why:"retry" as const};
  const deferred = {...pending,wakes:[retry]};
  expect(next(deferred,{kind:"due",wake:retry,signal:"transfer"})).toEqual(deferred);
  const observing = next(pending,{kind:"due",wake,signal:"transfer"},"observe-transfer");
  expect(observing.transfers).toEqual(pending.transfers);
  expect(observing.wakes).toEqual([]);
  expect(next(observing,{kind:"due",wake,signal:"transfer"})).toEqual(observing);
});

test("an unknown add survives restart and reconciles once before poll, verification, batch activation and notification", () => {
  const added = reply(declared(), files("declared"), "add");
  const restarted = JSON.parse(JSON.stringify(added)) as Slice;
  const waiting = reply(restarted, { kind: "unknown", reason: "uncertain-effect" }, "reconcile");
  expect(waiting.intents.at(-1)?.action).toMatchObject({ original: added.intents.at(-1)!.id, placement });
  const pending = reply(waiting, { kind: "transfer", value: receiving });
  const wake = pending.wakes[0];
  expect(wake.why).toBe("transfer-poll");
  const polling = next(pending, { kind: "due", wake }, "observe-transfer", wake.at);
  const checking = reply(polling, { kind: "transfer", value: transfer }, "inspect");
  const privateCopies = reply(inspected(checking), files("observed"), "publish");
  expect(privateCopies.versions.map(v => v.status)).toEqual(["private", "private"]);
  const first = proof(privateCopies);
  if (first.kind !== "publication") throw Error();
  expect(() => reply(privateCopies, { ...first, value: { ...first.value, bindings: [{ ...bindings[0], revision: "other" }] } })).toThrow("Receipt");
  const partiallyReady = reply(privateCopies, first, "publish");
  expect(partiallyReady.versions.every(v => v.status === "private")).toBe(true);
  const ready = reply(partiallyReady, proof(partiallyReady), "notify");
  const notified = reply(ready, { kind: "delivered", notice: ready.notices[0] });
  expect(notified.versions.every(v => v.status === "active")).toBe(true);
  expect(notified.notices.map(n => n.state)).toEqual(["delivered"]);
  expect(notified.registrations?.map(r=>r.id)).toEqual([added.intents[0]!.id]);
  expect(notified.intents).toEqual([]);
  expect(notified.receipts).toEqual([]);
});

test("a reconciled registration needs a current grant before starting", () => {
  const added=reply(declared(),files("declared"),"add");
  const pending=reply(added,{kind:"unknown",reason:"uncertain-effect"},"reconcile");
  const receipt={intent:pending.intents.at(-1)!.id,at,
    result:{kind:"transfer",value:{...receiving,state:"stopped"}}} as const;
  const demands=[...pending.demands,{...pending.demands[0]!,actor:"second",id:"new"}];
  const registration={catalog:"c",demands};
  const accepted=next(pending,{kind:"receipt",receipt,registration},"resume-transfer");
  expect(accepted.demands).toEqual(demands);
  expect(accepted.transfers).toEqual([receipt.result.value]);
  expect(accepted.intents.at(-1)?.action).toEqual({kind:"resume-transfer",transfer:receiving.id});
  for (const changed of [
    {...registration,catalog:"other"},
    {...registration,demands:demands.slice(1,2)},
    {...registration,demands:demands.map(d=>({...d,generation:2}))},
    {...registration,demands:demands.map(d=>({...d,pin:{kind:"release" as const,id:"B"}}))},
  ]) {
    const held=next(pending,{kind:"receipt",receipt,registration:changed});
    expect(held.transfers).toEqual([receipt.result.value]);
    expect(held.intents).toEqual([]);
    expect(held.registrations).toEqual(pending.registrations);
  }
});

test("a stale decision cannot be applied against different authority", () => {
  const s = initial();
  const decision = step(s, { id: "event", at, event: { kind: "requested", demand: s.demands[0] } });
  expect(() => apply({ ...s, guards: [{ ...s.guards[0], revision: "changed" }] }, decision)).toThrow("Stale");
});

function withIncumbents() {
  const setup = initial();
  const input = { ...key("observed"), stage: "observed" as const, release: "previous" };
  setup.versions = items.map((item, index): Version => ({
    id: "old" + item, item, status: "active", edition: [], quality: quality("B"),
    content: { kind: "whole", content: [{ index, file: "old" + index, revision: "r", role: "primary",
      inspection: "previous", reading: { input, assistance: { kind: "off" } }, bundle: "old" + item }] },
  }));
  return setup;
}

test("verified upgrades preserve the incumbent through both proofs and send no new notice", () => {
  const setup = withIncumbents();
  const added = reply(declared(found(setup)), files("declared"), "add");
  const checking = reply(added, { kind: "transfer", value: transfer }, "inspect");
  const privateCopies = reply(inspected(checking), files("observed"), "publish");
  const firstProof = reply(privateCopies, proof(privateCopies), "publish");
  expect(firstProof.versions.filter(v => v.status === "active")).toEqual([...setup.versions]);
  const ready = reply(firstProof, proof(firstProof));
  expect(ready.versions.filter(v => v.status === "superseded").map(v => v.id)).toEqual(["oldone", "oldtwo"]);
  expect(ready.versions.filter(v => v.status === "active")).toHaveLength(2);
  expect(ready.notices).toBeEmpty();
});

test("a fixed release cannot trigger fallback search while an unpinned neighbor still can", () => {
  const setup = initial();
  setup.demands = setup.demands.map(d => ({...d, pin:{kind:"release",id:"absent"}}));
  const unavailable = next(setup,{kind:"requested",demand:setup.demands[0]});
  expect(unavailable.wakes).toEqual([]);
  const late = next(unavailable,{kind:"batch",input:{key:batch,listings:[listings[0],listings[1]]}}, "read-listings");
  const rejected = reply(late,{kind:"listings-read",value:reading});
  expect(rejected.attempts).toEqual([]);
  expect(rejected.wakes).toEqual([]);

  const mixed = initial();
  mixed.demands = [setup.demands[0],mixed.demands[1]];
  const searched = next(mixed,{kind:"requested",demand:mixed.demands[0]},"search");
  expect(searched.intents.at(-1)?.action).toMatchObject({items:["two"]});
  const retry = reply(searched,{kind:"discovery",search:{...search,items:["two"],status:"empty"},batches:[]});
  const wake = retry.wakes[0]!;
  expect(next(retry,{kind:"due",wake},"search",wake.at).intents.at(-1)?.action).toMatchObject({items:["two"]});
});

test("all simultaneous pins constrain selection, including a late pin before activation", () => {
  const setup = withIncumbents();
  setup.demands = setup.demands.flatMap(d => [
    {...d, pin:{kind:"release" as const,id:"A"}},
    {...d, id:d.id+"other",actor:"other",pin:{kind:"release" as const,id:"B"}},
  ]);
  const requested = next(setup, {kind:"batch",input:{key:batch,listings:[listings[0],listings[1]]}}, "read-listings");
  const stopped = reply(requested,{kind:"listings-read",value:reading});
  expect(stopped.attempts).toEqual([]);
  expect(stopped.versions).toEqual(setup.versions);

  const allowed = withIncumbents();
  const added = reply(declared(found(allowed)), files("declared"), "add");
  const checked = reply(added,{kind:"transfer",value:transfer},"inspect");
  const staged = reply(inspected(checked),files("observed"),"publish");
  const late = next(staged,{kind:"requested",demand:{...allowed.demands[0],id:"other",actor:"other",pin:{kind:"release",id:"B"}}});
  const result = reply(late,proof(late));
  expect(result.versions.filter(v=>v.status==="active")).toEqual([...allowed.versions]);
  expect(result.versions.some(v=>v.status==="superseded")).toBe(false);
});

test.each(["declared","observed"] as const)("a pinned edition cannot change in the %s file list", stage => {
  const setup = withIncumbents();
  setup.demands = setup.demands.map(d => ({...d,pin:{kind:"edition",id:"selected"}}));
  const listings = structuredClone(reading);
  for (const prospect of listings.results[0].prospects) prospect.edition=[["edition","selected"]];
  const requested = reply(found(setup), {kind:"listings-read",value:listings},"get-file-list");
  const declared = reply(requested,{kind:"file-list",input:{key:key("declared"),members}},"read-files");
  const proposed = files("declared");
  if (proposed.kind!=="files-read") throw Error();
  if (stage==="observed") for (const b of proposed.value.bundles) b.edition=[["edition","selected"]];
  const result = stage==="declared" ? reply(declared,proposed)
    : reply(inspected(reply(reply(declared,proposed,"add"),{kind:"transfer",value:transfer},"inspect")),files("observed"));
  expect(result.versions).toEqual(setup.versions);
  expect(result.attempts.every(a=>a.phase==="rejected")).toBe(true);
  expect(result.intents.some(i=>i.action.kind==="publish")).toBe(false);
});

test("each member needs its own local proof until the entire group activates",()=>{
  const state=localState();
  const event={kind:"requested",demand:state.demands[0]!} as const;
  const first=next(state,event,"publish");
  const second=reply(first,proof(first),"publish");
  expect(second.versions.map(v=>v.status)).toEqual(["private","private"]);
  const complete=reply(second,proof(second),"notify");
  expect(complete.versions.filter(v=>v.status==="active").map(v=>v.item)).toEqual([...items]);
  const stale=reply({...second,local:state.local.slice(1)},proof(second),"search");
  expect(stale.intents.at(-1)!.action).toMatchObject({items:["one"]});
  expect(stale.versions.map(v=>v.status)).toEqual(["retired","private"]);
  const partial=next({...state,local:state.local.slice(0,1)},event,"search");
  expect(partial.intents.at(-1)!.action).toMatchObject({items:["two"]});
});

test("sharing an ordered recording requires a verified gap-free sequence under both requests",()=>{
  const state=localState();
  state.demands=[state.demands[0]!];
  const source=state.local[0]!;
  const [a,b]=state.local.map(l=>l.version.content);
  state.local=[source];
  if (a?.kind!=="whole" || b?.kind!=="whole") throw Error("Missing test inputs");
  const version=source.version;
  version.content={kind:"parts",group:"set",availability:"best-effort",end:{kind:"open"},
    parts:[{position:1,content:a.content},{position:2,content:b.content}]};
  const event={kind:"requested",demand:state.demands[0]!} as const;
  next(state,event,"search");
  state.policy.sequenceRules=[{format:"arbitrary",playback:"gap-free"}];
  const valid=next(state,event,"publish");
  expect(valid.intents.at(-1)?.action).toMatchObject({bindings});
  const gap={id:"gap",revision:"r",item:"one",group:"set",knownThrough:3,end:{kind:"open"},evidence:["third"]} as const;
  next({...state,extents:[gap]},event,"search");
  next({...state,local:[{...source,extents:[{...gap,item:version.item}]}]},event,"search");
  next({...state,local:[{...source,files:source.files.slice(0,1)}]},event,"search");
  version.content.parts[1]!.position=3;
  next(state,event,"search");
});

test("a defect must cite the inspection bound to the active version, even if another check saw the same bytes", () => {
  const state = withIncumbents();
  const input = { ...key("observed"), stage: "observed" as const, release: "previous" };
  const expected = { ...key("declared"), release: "previous" };
  state.inspections = ["previous","unrelated"].map(id => ({id, input, expected, checkedAt:at,
    bindings:[{file:"old0", index:0, revision:"r"}]}));
  const defect = {
    id:"problem", item:"one", version:"oldone", file:"old0", problem:"withdrawn-release" as const,
    source:{release:"previous",identity:expected.revision}, evidence:{kind:"check" as const,inspection:"previous"},
  };
  for (const stale of [
    {...defect,version:"oldtwo"}, {...defect,file:"old1"}, {...defect,source:{...defect.source,identity:"other"}},
    {...defect,evidence:{...defect.evidence,inspection:"unrelated"}},
  ]) expect(next(state,{kind:"defect",defect:stale})).toEqual(state);
  expect(next(state,{kind:"defect",defect},"search").defects).toEqual([defect]);
});

test("a completed promotion can record a new defect but cannot open a competing repair", () => {
  const added = reply(declared(found(withIncumbents())), files("declared"), "add");
  const checking = reply(added, { kind: "transfer", value: transfer }, "inspect");
  const staged = reply(inspected(checking), files("observed"), "publish");
  const first = reply(staged, proof(staged), "publish");
  const done = reply(first, proof(first));
  const active = done.versions.find(v => v.status==="active" && v.item==="one")!;
  const defect = { id:"problem",item:active.item,version:active.id,file:"file0",problem:"wrong-content" as const,
    evidence:{kind:"report" as const,actor:"u",demand:"done",generation:1} };
  const reported = next(done,{kind:"defect",defect});
  expect(reported).toEqual({...done,defects:[defect]});
});
