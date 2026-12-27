import { expect, test } from "bun:test";
import { apply, step } from "@podible/engine/step";
import type { Action, Decision, Event, Receipt, Slice } from "@podible/engine/values/engine";
import type { BatchKey, Coverage, Description, FileKey, Member, Some } from "@podible/engine/values/evidence";

type Contribution = { item: string, positions?: Some<number>, end?: number, group?: string, encoding?: string, language?: string,
  quality?: Description["quality"], edition?: Description["edition"] };
type Offer = { id: string, separate?: boolean, contributions: Some<Contribution>, declared?: Some<Contribution>, observed?: Some<Contribution> };
const part = (id: string, positions: Some<number>, end?: number, group = "standard"): Offer =>
  ({ id, contributions: [{ item: "item", positions, end, group }] });
const many = <T>(rows: readonly T[]): Some<T> => [rows[0], ...rows.slice(1)];
const isPublish = (action: Action): action is Action & { kind: "publish" } => action.kind === "publish";
const basis = { work: "work", catalog: "catalog", format: "holdout", reader: "reader", schema: "schema" };
const itemDemand = (item: string, actor = "a") => ({ id: actor + item, actor, item, generation: 1,
  purpose: "library", state: "wanted", source: "direct" } as const);

function initial(ids: Some<string> = ["item"], playback: "gap-free" | "require-end" = "gap-free"): Slice {
  return {
    guards: [{ scope: "catalog", id: basis.work, revision: basis.catalog }],
    catalog: { work: basis.work, revision: basis.catalog, queries: [],
      items: ids.map(id => ({ id, format: basis.format, identity: [] })),
      fields: [{ key: "encoding", values: "name", evidence: "either", use: ["join", "quality"] },
        { key: "language", values: "name", evidence: "either", use: ["join", "identity"] }] },
    policy: { revision: "1", assistance: { mode: "off" }, maxAttempts: 8, maxBatch: 50, maxInspections: 8,
      maxWaitMs: 5000, maxPlans: 10, sequenceRules: [{ format: basis.format, playback }],
      profiles: ids.map(item => ({ item, profile: { tiers: [], exclude: [], prefer: [], minimumGain: 0 } })) },
    searches: [{ status: "due", items: ids, endpoint: "source", query: "q" }],
    devices: [{ device: "device", online: true, reservedBytes: 0, availableBytes: 500 }],
    demands: ids.map(item => itemDemand(item)), admissions: [], readings: [], batches: [], extents: [], fileLists: [],
    acquisitions: [], attempts: [], transfers: [], files: [], versions: [], inspections: [], publications: [],
    defects: [], notices: [], ownership: [], intents: [], receipts: [], wakes: [],
  };
}

function coverage<T>(source: Contribution, value: T, description: Description): Coverage<T> {
  if (!source.positions) return { kind: "whole", content: value };
  return { kind: "parts", group: source.group!, parts: many(source.positions.map(position => ({ position, content: value }))),
    end: source.end ? { kind: "stated", total: source.end, basis: "count", cites: description.cites } : { kind: "open" } };
}
function describe(source: Contribution, listing: string): Description {
  return { id: listing + ":" + source.item, item: source.item, quality: source.quality ?? [["encoding", source.encoding ?? "a"]],
    edition: source.edition ?? (source.language ? [["language", source.language]] : []), observed: [],
    cites: [{ kind: "label", field: "position", listing }] };
}

// Replay one turn at a time with synthetic observations and a real JSON restart
// between every commit. A release can share a file or have one per item.
function drive(s: Slice, releases: Offer[], revision = "first", mode: "normal" | "hold" | "arrival" | "before-add" = "normal",
  retained: Offer[] = []) {
  const batch: BatchKey = { ...basis, kind: "listings", batch: revision, revision };
  const at = (mode !== "arrival" && s.wakes[0]?.at) || "2026-01-01T00:00:00.000Z";
  const key = (release: string, stage: FileKey["stage"]) => ({ ...basis, release, revision: release + stage, kind: "files" as const, stage });
  const offer = (id:string) => [...releases,...retained].find(o => o.id === id)!;
  const members = (id:string) => many((offer(id).separate ? offer(id).contributions : [null])
    .map((_,index) => ({index,bytes:1})));
  const actions: Action[] = [];
  const admissions = releases.map(({ id }) => ({ release: id, approval: "granted" as const, revision,
    placement: { client: "client", target: id, root: "root", device: "device" } }));
  const input = () => ({ key: batch, listings: many(releases.map(({ id }) =>
    ({ id, source: { source: "source", externalId: id, revision }, bytes: members(id).length }))) });
  function external(action: Action): Receipt["result"] {
    actions.push(action);
    switch (action.kind) {
      case "search": {
        s.admissions = admissions;
        if (!releases.length) return { kind: "discovery", search: { ...action, status: "empty" }, batches: [] };
        return { kind: "discovery", search: { ...action, status: "answered" }, batches: [input()] };
      }
      case "read-listings": return { kind: "listings-read", value: {
        key: { input: batch, assistance: { kind: "off" } }, results: many(releases.map(({ id, contributions }) => ({
          listing: id, leads: [], conflicts: [], unresolved: [], prospects: contributions.map(c =>
            ({ ...describe(c, id), coverage: coverage(c, "advertised" as const, describe(c, id)) })),
        }))) } };
      case "get-file-list": return { kind: "file-list", input: { key: key(action.release, "declared"), members: members(action.release) } };
      case "read-files": {
        const release = offer(action.key.release);
        return { kind: "files-read", value: { key: { input: action.key, assistance: { kind: "off" } },
          conflicts: [], unresolved: [], bundles: (release[action.key.stage] ?? release.contributions).map((c,index) => ({ ...describe(c, release.id),
            coverage: coverage<Some<Member>>(c, [{ index: release.separate ? index : 0, role: "primary" }], describe(c, release.id)) })) } };
      }
      case "add": return { kind: "transfer", value: { id: "t:" + action.release, release: action.release,
        placement: action.placement, authority: "managed", protection: action.access.kind, obligation: "open", seededSeconds: 0,
        state: mode === "normal" ? "seeding" : "receiving", bindings: [], members: members(action.release).map(({index}) => ({index, complete:mode === "normal"})) } };
      case "observe-transfer": return { kind: "transfer", value: {
        ...s.transfers.find(t => t.id === action.transfer)!, state: "seeding", members: s.transfers.find(t => t.id === action.transfer)!.members.map(m=>({...m,complete:true})),
      } };
      case "inspect": {
        const input = { ...key(action.release, "observed"), stage: "observed" as const };
        const indices = members(action.release);
        const files = many(indices.map(({index}) => {
          const id = indices.length === 1 ? action.release : action.release + ":" + index;
          return { id, revision: "f", device: "device", pathRef: id, bytes: 1 };
        }));
        return { kind: "inspected", input: { key: input, members:indices }, files,
          inspection: { input, id: action.release, checkedAt: at, transfer: action.transfer, expected: action.expected,
            bindings: many(files.map(({id,revision},index)=>({index,file:id,revision}))) } };
      }
      case "publish": return { kind: "publication", value: { id: "p:" + action.version,
        destination: action.destination, version: action.version, bindings: action.bindings,
        result: { kind: "ready", proof: "proof-" + action.version, at } } };
      case "notify": return { kind: "delivered", notice: action.notice };
      default: throw Error("Unexpected action " + action.kind);
    }
  }
  let event: Event = s.wakes.length ? { kind: "due", wake: s.wakes[0] } : { kind: "requested", demand: s.demands[0] };
  if (mode === "arrival") {
    s = { ...s, admissions: [...s.admissions, ...admissions] };
    event = { kind: "batch", input: input() };
  }
  for (let turn = 0; turn < 64; turn++) {
    const d: Decision = step(s, { id: revision + turn, at, event });
    s = JSON.parse(JSON.stringify(apply(s, d)));
    if (!d.effects.length || (mode === "before-add" && d.effects[0].action.kind === "add"))
      return { s, actions, adds: actions.flatMap(a => a.kind === "add" ? [a.release] : []),
      ready: s.versions.filter(v => v.status === "active"), reasons: d.reasons };
    const intent = d.effects[0];
    event = { kind: "receipt", receipt: { intent: intent.id, at, result: external(intent.action) } };
  }
  throw Error("Engine did not settle");
}

test("an independent episode starts during an unfinished transfer without moving its poll or losing its grant", () => {
  const one: Offer = { id: "one", contributions: [{ item:"1" }] };
  const two: Offer = { id: "two", contributions: [{ item:"2" }] };
  const duplicate: Offer = { ...one, id:"another-source" };
  const first = drive(initial(["1","2"]), [one], "initial", "hold");
  expect(first.adds).toEqual(["one"]);
  expect(first.s.wakes).toMatchObject([{ subject:"t:one", why:"transfer-poll" }]);
  const arrival = drive(first.s, [duplicate,two], "fresh", "arrival");
  expect(arrival.actions.map(a=>a.kind)).toEqual(["read-listings","get-file-list","read-files","add"]);
  expect(arrival.adds).toEqual(["two"]);
  expect(arrival.s.wakes).toEqual([first.s.wakes[0],expect.objectContaining({ subject:"t:two", why:"transfer-poll" })]);
  expect(arrival.s.acquisitions.map(a=>a.id)).toEqual(first.s.acquisitions.map(a=>a.id));
  const checked = drive(arrival.s,[one,two],"poll-one");
  expect(checked.ready).toEqual([]);
  expect(checked.s.wakes).toEqual([arrival.s.wakes[1]]);
  expect(checked.s.acquisitions[0].remainingItems).toBeUndefined();
  const completed = drive(checked.s,[one,two],"poll-two");
  expect(completed.adds).toEqual([]);
  expect(completed.ready.map(v=>v.item)).toEqual(["1","2"]);
  expect(completed.s.wakes).toEqual([]);
  expect(completed.s.notices).toHaveLength(1);
  const tight = drive({...first.s,devices:[{...first.s.devices[0]!,availableBytes:1}]},[two],"limited","arrival");
  expect(tight.adds).toEqual([]);
  expect(tight.s.wakes).toEqual(first.s.wakes);
});

test("an open three-release sequence extends once even when 5 arrives before 4", () => {
  const first = drive(initial(), [part("third", [3]), part("first", [1]), part("second", [2])]);
  expect(first.adds).toEqual(["first", "second", "third"]);
  expect(first.ready[0].content).toMatchObject({ kind: "parts", availability: "best-effort" });
  const pending = drive({ ...initial(), versions: first.ready, files: first.s.files, extents: first.s.extents },
    [part("fifth", [5]), part("wrong", [4], 5, "different"), part("repeat", [2])], "second");
  expect(pending.adds).toEqual(["fifth"]);
  expect(pending.ready).toEqual(first.ready);
  expect(pending.s.acquisitions[0].phase).toBe("waiting");
  expect(pending.reasons.map(r => r.reason)).toContain("gap");
  const complete = drive(pending.s, [part("fourth", [4]), part("fifth", [5])], "third");
  expect(complete.adds).toEqual(["fourth"]);
  expect(complete.ready).toHaveLength(1);
  expect(complete.actions.filter(a => a.kind === "notify")).toHaveLength(0);
  const published = complete.actions.find(isPublish)!;
  expect(published.bindings.map(m => m.file)).toEqual(["first", "second", "third", "fourth", "fifth"]);
});

test("a complete pack beats its separate parts and reuses a single physical file", () => {
  const outcome = drive(initial(), [part("one", [1], 3), part("two", [2], 3), part("three", [3], 3), part("pack", [1, 2, 3], 3)]);
  expect(outcome.adds).toEqual(["pack"]);
  expect(outcome.ready[0].content).toMatchObject({ kind: "parts", availability: "complete" });
  expect(outcome.actions.find(isPublish)?.bindings).toHaveLength(1);
});

test("a shared file for two positions waits for the required last position", () => {
  const first = drive(initial(["item"], "require-end"), [part("shared", [1, 2], 3)]);
  expect(first.ready).toHaveLength(0);
  const final = drive(first.s, [part("last", [3], 3)], "last");
  expect(final.adds).toEqual(["last"]);
  expect(final.actions.find(isPublish)?.bindings.map(b => b.file)).toEqual(["shared", "last"]);
});

test("a known internal gap survives a duplicate listing, incompatible encoding, and repeated empty progress", () => {
  const incomplete = [part("first", [1], 3), part("third", [3], 3)];
  const first = drive(initial(), incomplete);
  expect(first.adds).toEqual(["first", "third"]);
  expect(first.ready).toHaveLength(0);
  expect(first.s.wakes).toMatchObject([{ at: "2026-01-01T00:00:05.000Z", why: "retry" }]);
  const wrong = part("alternate", [2], 3);
  wrong.contributions[0].encoding = "b";
  const again = drive(first.s, [...incomplete, wrong], "again");
  expect(again.actions.map(a => a.kind)).toEqual(["search", "read-listings"]);
  expect(again.ready).toHaveLength(0);
  expect(again.s.wakes).toMatchObject([{ at: "2026-01-01T00:00:10.000Z", why: "retry" }]);
  const complete = drive(again.s, [part("second", [2], 3)], "complete");
  expect(complete.adds).toEqual(["second"]);
  expect(complete.actions.find(isPublish)?.bindings.map(b => b.file)).toEqual(["first", "second", "third"]);
});

test("a duplicate or unrelated recording never restarts an active gap-free sequence", () => {
  const first = drive(initial(), [part("first", [1])]);
  const result = drive({ ...initial(), versions: first.ready, files: first.s.files, extents: first.s.extents },
    [part("first", [1]), part("different", [2], 2, "other")], "again");
  expect(result.ready).toEqual(first.ready);
  expect(result.actions.map(a => a.kind)).toEqual(["search", "read-listings"]);
  expect(result.s.wakes).toEqual([]);
  expect(result.s.acquisitions[0].phase).toBe("satisfied");
});

test("newly learned join fields constrain the whole recording and gaps have their own search interval", () => {
  const s = initial();
  s.policy.retryIntervalMs = 3_600_000;
  const second = part("b", [2], 3), wrong = part("c", [3], 3), correct = part("d", [3], 3);
  second.contributions[0].language = "en";
  wrong.contributions[0].language = "es";
  correct.contributions[0].language = "en";
  const partial = drive(s, [part("a", [1], 3), second, wrong]);
  expect(partial.adds).toEqual(["a", "b"]);
  expect(partial.ready).toHaveLength(0);
  expect(partial.s.wakes[0].at).toBe("2026-01-01T01:00:00.000Z");
  const final = drive(partial.s, [correct], "correct");
  expect(final.adds).toEqual(["d"]);
  expect(final.ready[0].edition).toEqual([["language", "en"]]);
});

test("mismatched file claims fail before transfer or activation, then the next source is tried", () => {
  const mismatch = part("different", [1], 1, "other").contributions;
  const first = drive(initial(), [{ ...part("a", [1], 1), declared: mismatch },
    { ...part("b", [1], 1), observed: mismatch }, part("c", [1], 1)]);
  expect(first.adds).toEqual(["b", "c"]);
  expect(first.s.attempts.map(a => a.phase)).toEqual(["rejected", "rejected", "checked"]);
  expect(first.actions.filter(isPublish).map(a => a.bindings[0].file)).toEqual(["c"]);
});

test("two owners share a double episode, then get the remaining episode from another transfer", () => {
  const s = initial(["1", "2", "3"]);
  s.demands = [itemDemand("1"), itemDemand("2"), itemDemand("2", "b"), itemDemand("3", "b")];
  const final = drive(s, [{ id: "double", contributions: [{ item: "1" }, { item: "2" }] },
    { id: "third", contributions: [{ item: "3" }] }]);
  expect(final.adds).toEqual(["double", "third"]);
  expect(final.ready).toHaveLength(3);
  expect(final.s.acquisitions[0].remainingItems).toBeUndefined();
  expect(final.s.notices.map(n => n.actor)).toEqual(["a", "b"]);
  expect(final.actions.filter(isPublish).map(a => a.bindings[0].file)).toEqual(["double", "double", "third"]);
});

test("a verified subset activates once and hands off only the missing independent items", () => {
  const s = initial(["1", "2", "3"]);
  s.demands = [itemDemand("1"), itemDemand("2"), itemDemand("3", "b")];
  const first = drive(s, [{ id: "double", contributions: [{ item: "1" }, { item: "2" }] }]);
  const acquisition = first.s.acquisitions[0];
  expect(acquisition).toMatchObject({ phase: "satisfied", remainingItems: ["3"] });
  expect(first.ready.map(v => v.item)).toEqual(["1", "2"]);
  expect([...first.ready.map(v => v.item), ...acquisition.remainingItems!].sort()).toEqual(["1", "2", "3"]);
  expect(first.s.notices.map(n => n.actor)).toEqual(["a"]);
  expect(first.s.wakes).toEqual([]);

  const recovery = initial(many(acquisition.remainingItems!));
  recovery.policy.retryIntervalMs = 1_800_000;
  recovery.demands = [itemDemand("3", "b")];
  const pending = drive(recovery, [], "empty");
  expect(pending.s.acquisitions[0].phase).toBe("waiting");
  expect(pending.actions.map(a => a.kind)).toEqual(["search"]);
  expect(pending.s.wakes).toMatchObject([{ why: "retry", at: "2026-01-01T00:30:00.000Z" }]);
  const final = drive(pending.s, [{ id: "last", contributions: [{ item: "3" }] }], "retry");
  expect(final.actions[0]).toMatchObject({ kind: "search", items: ["3"] });
  expect(final.adds).toEqual(["last"]);
  expect(final.ready.map(v => v.item)).toEqual(["3"]);
  expect(final.s.notices.map(n => n.actor)).toEqual(["b"]);
});

test("an unaired item is outside the eligible set and is never handed off early", () => {
  const s = initial(["1", "2", "3"]);
  s.catalog.items[2].eligibleAt = "2026-01-02T00:00:00.000Z";
  const first = drive(s, [{ id: "double", contributions: [{ item: "1" }, { item: "2" }] }]);
  expect(first.ready.map(v => v.item)).toEqual(["1", "2"]);
  expect(first.s.acquisitions[0]).toMatchObject({ phase: "satisfied", items: ["1", "2"] });
  expect(first.s.acquisitions[0].remainingItems).toBeUndefined();
});

test("the eighth independent transfer finishes at either cap and only the ninth is handed off", () => {
  const items = many(Array.from({ length: 9 }, (_, i) => String(i + 1)));
  const offers: Offer[] = items.map(item => ({ id: item, contributions: [{ item }] }));
  for (const cap of ["maxAttempts", "maxInspections"] as const) {
    const s = initial(items);
    s.policy.maxAttempts = s.policy.maxInspections = 9;
    s.policy[cap] = 8;
    const first = drive(s, offers);
    expect(first.actions.filter(a => a.kind === "get-file-list")).toHaveLength(8);
    expect(first.adds).toEqual(items.slice(0, 8));
    expect(first.ready.map(v => v.item)).toEqual(items.slice(0, 8));
    expect(first.s.acquisitions[0]).toMatchObject({ phase: "satisfied", remainingItems: ["9"] });
    const successor = drive(initial(many(first.s.acquisitions[0].remainingItems!)), offers, "next");
    expect(successor.adds).toEqual(["9"]);
    expect(successor.s.acquisitions[0].remainingItems).toBeUndefined();
  }
});

test("hitting the same cap on one recording cannot publish a prefix or split off its last position", () => {
  const first = drive(initial(), Array.from({ length: 9 }, (_, i) => part(String(i + 1), [i + 1], 9)));
  expect(first.adds).toHaveLength(8);
  expect(first.s.acquisitions[0].phase).toBe("exhausted");
  expect(first.s.acquisitions[0].remainingItems).toBeUndefined();
  expect(first.actions.some(isPublish)).toBe(false);
  expect(first.ready).toHaveLength(0);
});

test("an incomplete ordered item never becomes the remainder of a whole-item handoff", () => {
  const first = drive(initial(["item", "other"]), [part("first", [1], 2), { id: "other", contributions: [{ item: "other" }] }]);
  expect(first.s.acquisitions[0].phase).toBe("waiting");
  expect(first.s.acquisitions[0].remainingItems).toBeUndefined();
  expect(first.ready).toHaveLength(0);
  expect(first.actions.some(isPublish)).toBe(false);
});

test("replacing a whole item requires a verified identity and a complete stated extent", () => {
  const original = drive(initial(),[{id:"incumbent",contributions:[{item:"item",language:"en",encoding:"a"}]}]);
  expect(original.ready).toHaveLength(1);
  const replacement = (offers: Offer[]) => {
    const state = initial();
    state.policy.profiles = [{item:"item",profile:{
      tiers:[[["encoding","b"]],[["encoding","a"]]],prefer:[],exclude:[],minimumGain:1,
    }}];
    return drive({...state,versions:original.ready,files:original.s.files},offers,"replacement");
  };
  const segment = (pos:number, end?:number) => {
    const offer = part("section-"+pos,[pos],end);
    offer.contributions[0].encoding = "b";
    offer.contributions[0].language = "en";
    return offer;
  };
  const open = replacement([segment(1),segment(2)]);
  expect(open.adds).toEqual([]);
  expect(open.ready).toEqual(original.ready);
  const incomplete = replacement([segment(1,3),segment(3,3)]);
  expect(incomplete.ready).toEqual(original.ready);
  expect(incomplete.actions.some(isPublish)).toBe(false);
  for (const stage of ["declared","observed"] as const) {
    const second = segment(2,2);
    second[stage] = [{...second.contributions[0],language:"es"}];
    const changed = replacement([segment(1,2),second]);
    expect(changed.ready).toEqual(original.ready);
    expect(changed.actions.some(isPublish)).toBe(false);
    expect(changed.adds.includes(second.id)).toBe(stage==="observed");
  }
  const complete = replacement([segment(1,2),segment(2,2)]);
  expect(complete.ready[0].content).toMatchObject({kind:"parts",availability:"complete"});
  expect(complete.s.versions.find(v=>v.id===original.ready[0].id)?.status).toBe("superseded");
});

// The symbols deliberately have no media meaning. Identity and quality are
// distinct inputs, and an advertised position is never a verified binding.
const tier = (value: string): Description["quality"] => [["k17", value]];
const marker = (value: string): Description["edition"] => [["k42", value]];
function rankedState(items: Some<string> = ["item"]) {
  const s = initial(items);
  s.catalog.fields = [
    { key:"k17", values:"name", evidence:"either", use:["join","quality"] },
    { key:"k42", values:"name", evidence:"either", use:["join","identity"] },
  ];
  s.policy.profiles = items.map(item => ({ item, profile: {
    tiers: ["v3","v2","v1","v0"].map(tier), minimumGain:1, prefer:[], exclude:[],
  } }));
  return s;
}

function replacementOffer(id: string, positions?: Some<number>, end?: number, value = "v2"): Offer {
  return { id, contributions: [{ item:"item", positions, end, group:"g91", edition:marker("m1"), quality:tier(value) }] };
}

function incumbent(end?: number) {
  const first = drive(rankedState(), [
    replacementOffer("old-1", [1], end, "v1"), replacementOffer("old-2", [2], end, "v1"),
  ], "original");
  expect(first.ready).toHaveLength(1);
  return { ...rankedState(), versions:first.ready, files:first.s.files, extents:first.s.extents };
}

function collected() {
  const items = ["x17","x18","x19"] as const;
  const entries = many(items.map(item=>({item,quality:tier("v1"),edition:marker("m1")})));
  const singles = drive(rankedState(items),entries.map(c=>({id:"solo-"+c.item,contributions:[c]})));
  expect(singles.ready).toHaveLength(3);
  const state: Slice = { ...rankedState(items), versions:singles.ready,
    inspections:singles.s.inspections,files:singles.s.files };
  state.catalog.itemSets = [{ id:"set",items }];
  const pack: Offer = { id:"all",separate:true,contributions:many([...entries].reverse()) };
  return {state,pack};
}

test("a complete equivalent set consolidates separate transfers using only their verified files", () => {
  const {state,pack} = collected();
  const done = drive(state,[pack],"reuse");
  const add = done.actions.find(a=>a.kind==="add");
  expect(add?.access).toEqual({ kind:"read-only",existing:[
    {index:0,file:"solo-x19",revision:"f"},{index:1,file:"solo-x18",revision:"f"},
    {index:2,file:"solo-x17",revision:"f"},
  ]});
  expect(done.actions.filter(isPublish)).toHaveLength(3);
  expect(done.ready).toHaveLength(3);
  expect(done.ready.every(v=>v.content.kind==="whole" && v.content.content[0].inspection==="all")).toBe(true);
  expect(done.s.notices).toEqual([]);
  const again = {...state,versions:done.ready,inspections:done.s.inspections,files:done.s.files};
  kept(again,[{...pack,id:"equivalent"}],true);
});

test("a failed read-only verification keeps the registration and ends the entire attempt on add, reconciliation or poll", () => {
  const {state, pack} = collected();
  const start = drive(state, [pack], "reuse", "before-add").s;
  const add = start.intents.at(-1)!.action;
  if (add.kind !== "add" || add.access.kind !== "read-only") throw Error("Expected a read-only add");
  const transfer = { id: "checked", release: pack.id, placement: add.placement, authority: "managed",
    protection: "read-only", state: "error", obligation: "open", seededSeconds: 0, bindings: [],
    members: add.access.existing.map(({ index }) => ({ index, complete: false })) } as const;
  function reply(s: Slice, result: Receipt["result"], at = "2026-01-01T00:00:00.000Z") {
    const intent = s.intents.at(-1)!.id;
    return apply(s, step(s, { id: intent, at, event: { kind: "receipt", receipt: { intent, at, result } } }));
  }
  const unknown = reply(start, { kind: "unknown", reason: "uncertain-effect" });
  expect(unknown.intents.at(-1)!.action.kind).toBe("reconcile");
  const checking = reply(start, { kind: "transfer", value: { ...transfer, state: "checking" } });
  const wake = checking.wakes[0]!;
  const polling = apply(checking, step(checking, { id: "poll", at: wake.at, event: { kind: "due", wake } }));
  expect(polling.intents.at(-1)!.action.kind).toBe("observe-transfer");
  for (const pending of [start, unknown, polling]) {
    const done = reply(pending, { kind: "transfer", value: transfer }, wake.at);
    expect(done.transfers).toEqual([transfer]);
    expect(done.attempts).toHaveLength(3);
    expect(done.attempts.every(a => a.phase === "rejected" && a.reason === "conflict")).toBe(true);
    expect(done.versions).toEqual(state.versions);
    expect(done.wakes).toEqual([]);
    expect(done.intents).toEqual(pending.intents);
    expect(done.acquisitions[0]!.phase).toBe("satisfied");
  }
  const normal = drive(initial(), [part("fresh", [1], 1)], "ordinary", "before-add").s;
  const ordinary = reply(normal, { kind: "transfer", value: { ...transfer, release: "fresh",
    placement: normal.admissions[0]!.placement, protection: "isolated-writes" } });
  expect(ordinary.attempts[0]!.phase).toBe("receiving");
  expect(ordinary.wakes[0]!.why).toBe("transfer-poll");
});

test("a partial or unproven set never receives permission to reuse the library", () => {
  const {state,pack} = collected();
  for(const itemSets of [[],[{id:"longer",items:["x17","x18","x19","absent"] as const}],
    [{id:"overlap-a",items:["x17","x18"] as const},{id:"overlap-b",items:["x18","x19"] as const}]])
    kept({...state,catalog:{...state.catalog,itemSets}},[pack],true);
  kept({...state,files:state.files.slice(1)},[pack],true);
  kept({...state,inspections:state.inspections.slice(1)},[pack],true);
  kept({...state,inspections:state.inspections.map(i=>({...i,transfer:"one"}))},[pack],true);
  kept({...state,files:state.files.map(f=>({...f,revision:"changed"}))},[pack],true);
  const pinned = state.demands.map(d=>d.item==="x18" ? {...d,pin:{kind:"release" as const,id:"chosen"}} : d);
  kept({...state,demands:pinned},[pack],true);
  const lower = many(pack.contributions.map((c,i)=>i===1 ? {...c,quality:tier("v0")} : c));
  kept(state,[{...pack,contributions:lower}],true);
  kept(state,[{...pack,contributions:many(pack.contributions.slice(1))}],true);
  for(const suspect of [{...pack,separate:false},{...pack,declared:lower},
    {...pack,declared:many(pack.contributions.slice(1))}]) {
    const result = kept(state,[suspect]);
    expect(result.adds).toEqual([]);
  }
  kept(state,[{...pack,observed:lower}]);
});

test("a shared release upgrades only the independent items it improves", () => {
  const items: Some<string> = ["x17","x18","x19"];
  const entries = (values: [string, string, string]) => many(items.map((item, i) =>
    ({ item, quality:tier(values[i]!), edition:marker("m1") })));
  const first = drive(rankedState(items), [{ id:"old-pack", contributions:entries(["v1","v2","v3"]) }]);
  expect(first.ready).toHaveLength(3);
  const state = { ...rankedState(items), versions:first.ready, files:first.s.files };
  const next = drive(state, [{ id:"new-pack", contributions:entries(["v2","v2","v2"]) }], "second");
  expect(next.adds).toEqual(["new-pack"]);
  expect(next.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["new-pack"]]);
  expect(next.ready).toHaveLength(3);
  expect(next.ready.find(v => v.item === "x17")?.quality).toEqual(tier("v2"));
  for (const item of ["x18","x19"]) expect(next.ready.find(v => v.item === item)).toEqual(first.ready.find(v => v.item === item));
  expect(next.s.acquisitions[0].phase).toBe("satisfied");
  expect(next.s.notices).toEqual([]);
});

test("an ordered replacement starts at one and publishes only the complete new files", () => {
  const state = incumbent(2);
  const next = drive(state, [replacementOffer("new-2",[2],2),replacementOffer("new-1",[1],2)], "swap");
  expect(next.adds).toEqual(["new-1","new-2"]);
  expect(next.ready).toHaveLength(1);
  expect(next.ready[0]).toMatchObject({ quality:tier("v2"), edition:marker("m1"), content:{
    kind:"parts", availability:"complete", end:{kind:"stated",total:2}, parts:[{position:1},{position:2}],
  } });
  expect(next.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["new-1","new-2"]]);
  expect(next.s.versions.find(v => v.id === state.versions[0].id)?.status).toBe("superseded");
  expect(next.s.notices).toHaveLength(0);
});

test("a compatible higher tier whole release can replace an ordered version without retaining its prefix", () => {
  const state = incumbent(2);
  const next = drive(state, [replacementOffer("new")], "whole");
  expect(next.adds).toEqual(["new"]);
  expect(next.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["new"]]);
  expect(next.ready[0]).toMatchObject({ quality:tier("v2"), content:{kind:"whole"} });
  expect(next.s.versions.find(v => v.id === state.versions[0].id)?.status).toBe("superseded");
  expect(next.s.notices).toEqual([]);
});

test("a partial upgrade keeps the old version until a later batch supplies the missing position", () => {
  const state = incumbent(2);
  const prior = replacementOffer("new-2",[2],2), missing = replacementOffer("new-1",[1],2);
  const first = drive(state, [prior], "partial");
  expect(first.ready).toEqual(state.versions);
  expect(first.actions.some(isPublish)).toBe(false);
  expect(first.actions.some(a => a.kind === "get-file-list" || a.kind === "add")).toBe(false);
  expect(first.s.acquisitions[0].phase).toBe("waiting");
  // Only the missing listing arrives. The retained offer can answer a file
  // request, but is absent from both the new page and subsequent searches.
  const second = drive(first.s, [missing], "missing", "arrival", [prior]);
  const checked = drive(second.s, [], "poll-1", "normal", [prior,missing]);
  const complete = drive(checked.s, [], "poll-2", "normal", [prior,missing]);
  const actions = [...second.actions,...checked.actions,...complete.actions];
  expect(actions.some(a => a.kind === "search")).toBe(false);
  expect(actions.flatMap(a => a.kind === "add" ? [a.release] : [])).toEqual(["new-1","new-2"]);
  expect(actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["new-1","new-2"]]);
  expect(complete.ready[0].quality).toEqual(tier("v2"));
});

function kept(state: Slice, offers: Offer[], beforeInspection = false) {
  const result = drive(state, offers, "keep");
  expect(result.ready).toEqual([...state.versions]);
  expect(result.actions.some(isPublish)).toBe(false);
  expect(result.s.versions.some(v => v.status === "private")).toBe(false);
  if (beforeInspection) expect(result.actions.some(a => a.kind === "get-file-list" || a.kind === "add")).toBe(false);
  return result;
}

test("a gap-free replacement of an open recording preserves best effort and never borrows old files", () => {
  const state = incumbent();
  const next = drive(state, [replacementOffer("new-2",[2]),replacementOffer("new-1",[1])], "upgrade");
  expect(next.ready[0]).toMatchObject({quality:tier("v2"),content:{
    kind:"parts",availability:"best-effort",end:{kind:"open"},parts:[{position:1},{position:2}],
  }});
  expect(next.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["new-1","new-2"]]);
  const strict = incumbent();
  strict.policy.sequenceRules = [{format:basis.format,playback:"require-end"}];
  kept(strict,[replacementOffer("unbounded",[1,2])],true);
});

test("short, gapped, conflicting or misnumbered replacements never displace an ordered item", () => {
  const state = incumbent(2);
  for (const offers of [
    [replacementOffer("unstated",[1,2])],
    [replacementOffer("short",[1],1)],
    [replacementOffer("no-start",[2],2)],
    [replacementOffer("zero",[0,1],2)],
    [replacementOffer("negative",[-1,2],2)],
    [replacementOffer("fraction",[1,1.5],2)],
    [replacementOffer("gap",[1,3],3)],
    [replacementOffer("one",[1],2),replacementOffer("two",[2],3)],
    [replacementOffer("one",[1],2),replacementOffer("another-one",[1],2)],
    [replacementOffer("one",[1],2),replacementOffer("two",[2],2,"v3")],
  ]) kept(state,offers,true);
});

test("a later position survives restart and blocks both a short new sequence and an unbounded whole replacement", () => {
  const state = incumbent();
  const later = drive(state,[replacementOffer("late-4",[4],undefined,"v1")],"later");
  expect(later.ready).toEqual(state.versions);
  expect(later.s.extents).toContainEqual(expect.objectContaining({knownThrough:4}));
  const recovered = { ...state, extents:later.s.extents };
  kept(recovered,[replacementOffer("new-pack",[1,2],2)],true);
  kept(recovered,[replacementOffer("new-whole")],true);
  const complete = drive(recovered,[replacementOffer("new-4",[1,2,3,4],4)],"complete");
  expect(complete.ready[0]).toMatchObject({ quality:tier("v2"),content:{
    kind:"parts",availability:"complete",end:{kind:"stated",total:4},
  } });
  expect(complete.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["new-4"]]);
});

test("ties, lower tiers, missing identity and changed edition evidence are not upgrades", () => {
  const state = incumbent(2);
  for (const positions of [undefined,[1,2]] as const) {
    for (const value of ["v1", "v0", "unknown"]) kept(state,[replacementOffer("other",positions,2,value)],true);
    for (const edition of [[],marker(""),marker("m2"),[...marker("m1"),...marker("m2")]]) {
      const offer = replacementOffer("other",positions,2);
      offer.contributions[0].edition = edition;
      kept(state,[offer],true);
    }
  }
  const unrelated = replacementOffer("other",[1,2],2);
  unrelated.contributions[0].group = "g92";
  kept(state,[unrelated],true);
});

test.each(["declared","observed"] as const)("changed %s files cannot authorize a partial or incompatible replacement", stage => {
  const state = incumbent(2);
  for (const change of [{ quality:tier("v1") },{ quality:tier("v3") },{ edition:marker("m2") },
    { edition:[] },{ group:"g92" },{ positions:[3] as const },{ end:3 }]) {
    const second = replacementOffer("new-2",[2],2);
    second[stage] = [{ ...second.contributions[0], ...change }];
    const candidate = kept(state,[replacementOffer("new-1",[1],2),second]);
    expect(candidate.adds.includes("new-2")).toBe(stage === "observed");
  }
  const whole = replacementOffer("new-whole");
  whole[stage] = [{ ...whole.contributions[0], edition:[] }];
  const attempt = kept(state,[whole]);
  expect(attempt.adds.includes("new-whole")).toBe(stage === "observed");
});

test("a same-tier extension keeps the verified prefix and fetches only the next position", () => {
  const state = incumbent();
  const extended = drive(state,[replacementOffer("old-1-again",[1],3,"v1"),replacementOffer("next",[3],3,"v1")],"extend");
  expect(extended.adds).toEqual(["next"]);
  expect(extended.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["old-1","old-2","next"]]);
  expect(extended.ready[0]).toMatchObject({quality:tier("v1"),content:{availability:"complete"}});
});
