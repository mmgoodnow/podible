import { expect, test } from "bun:test";
import { apply, step } from "@podible/engine/step";
import type { Action, Decision, Event, Receipt, Slice } from "@podible/engine/values/engine";
import type { BatchKey, Coverage, Description, FileKey, Member, Some } from "@podible/engine/values/evidence";

type Contribution = { item: string, positions?: Some<number>, end?: number, group?: string, encoding?: string, language?: string };
type Offer = { id: string, contributions: Some<Contribution>, declared?: Some<Contribution>, observed?: Some<Contribution> };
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
  return { id: listing + ":" + source.item, item: source.item, quality: [["encoding", source.encoding ?? "a"]],
    edition: source.language ? [["language", source.language]] : [], observed: [],
    cites: [{ kind: "label", field: "position", listing }] };
}

// Replay one turn at a time with synthetic observations and a real JSON restart
// between every commit. A release has one file, potentially shared across claims.
function drive(s: Slice, releases: Offer[], revision = "first", mode: "normal" | "hold" | "arrival" = "normal") {
  const batch: BatchKey = { ...basis, kind: "listings", batch: revision, revision };
  const at = (mode !== "arrival" && s.wakes[0]?.at) || "2026-01-01T00:00:00.000Z";
  const key = (release: string, stage: FileKey["stage"]) => ({ ...basis, release, revision: release + stage, kind: "files" as const, stage });
  const members = [{ index: 0, bytes: 1 }] as const;
  const actions: Action[] = [];
  const admissions = releases.map(({ id }) => ({ release: id, approval: "granted" as const, revision,
    placement: { client: "client", target: id, root: "root", device: "device" } }));
  const input = () => ({ key: batch, listings: many(releases.map(({ id }) =>
    ({ id, source: { source: "source", externalId: id, revision }, bytes: 1 }))) });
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
      case "get-file-list": return { kind: "file-list", input: { key: key(action.release, "declared"), members } };
      case "read-files": {
        const release = releases.find(o => o.id === action.key.release)!;
        return { kind: "files-read", value: { key: { input: action.key, assistance: { kind: "off" } },
          conflicts: [], unresolved: [], bundles: (release[action.key.stage] ?? release.contributions).map(c => ({ ...describe(c, release.id),
            coverage: coverage<Some<Member>>(c, [{ index: 0, role: "primary" }], describe(c, release.id)) })) } };
      }
      case "add": return { kind: "transfer", value: { id: "t:" + action.release, release: action.release,
        placement: action.placement, authority: "managed", protection: "isolated-writes", obligation: "open", seededSeconds: 0,
        state: mode === "normal" ? "seeding" : "receiving", bindings: [], members: [{ index: 0, complete: mode === "normal" }] } };
      case "observe-transfer": return { kind: "transfer", value: {
        ...s.transfers.find(t => t.id === action.transfer)!, state: "seeding", members: [{ index: 0, complete: true }],
      } };
      case "inspect": {
        const input = { ...key(action.release, "observed"), stage: "observed" as const };
        const file = { id: action.release, revision: "f", device: "device", pathRef: action.release, bytes: 1 };
        return { kind: "inspected", input: { key: input, members }, files: [file],
          inspection: { input, id: action.release, checkedAt: at, transfer: action.transfer, expected: action.expected,
            bindings: [{ index: 0, file: file.id, revision: file.revision }] } };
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
    if (!d.effects.length) return { s, actions, adds: actions.flatMap(a => a.kind === "add" ? [a.release] : []),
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
