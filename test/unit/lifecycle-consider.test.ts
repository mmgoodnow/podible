import { expect, test } from "bun:test";
import { apply, emptySlice, step } from "@podible/engine/step";
import type { Claim, Input, Receipt, Slice, VerifiedMember, Version, ViewObservation } from "@podible/engine/values/engine";
import type { BatchKey, Prospect, Terms } from "@podible/engine/values/evidence";

const basis = { work: "sample", format: "opaque", reader: "r", catalog: "one", schema: "1" };
const at = "2026-01-02T00:00:00.000Z";
const published: VerifiedMember = {
  inspection: "verified", index: 0, file: "f", revision: "1", role: "primary", bundle: "b",
  reading: { input: { ...basis, kind: "files", stage: "observed", release: "old", revision: "1" },
    assistance: { kind: "off" } },
};
const quality = (name: string): Terms => [["tier", name]];
function copy(item: string, name: string): Version {
  return { item, id: "held:" + item, status: "active", edition: [], quality: quality(name),
    content: { kind: "whole", content: [published] } };
}
function candidate(item: string, name: string): Prospect {
  return { id: "prospect:" + item, item, quality: quality(name), edition: [], observed: [],
    cites: [{kind: "label", listing: "release", field: "tier"}],
    coverage: { kind: "whole", content: "advertised" } };
}
const listing = (id: string) => ({ id, source: { source: "p", externalId: id, revision: "1" } });
const key = { ...basis, kind: "listings", batch: "arrival", revision: "1" } as const;
const batch = { key, listings: [listing("release")] } as const;
function input(...prospects: Prospect[]) {
  return { id: "arrival", at, event: { kind: "batch", input: batch, reading: {
    key: { input: key, assistance: { kind: "off" } },
    results: [{ listing: "release", prospects, leads: [], unresolved: [], conflicts: [] }],
  } } } as const;
}
function reply(intent: string, result: Receipt["result"]): Input {
  return { id: intent + ":receipt", at, event: { kind: "receipt", receipt: { intent, at, result } } };
}
type Item = Omit<Claim, "active"> & { active: Version | null | "unverified" };
function state(...items: Item[]): Slice {
  const profile = { tiers: [quality("gold"), quality("silver"), quality("bronze")], prefer: [], exclude: [], minimumGain: 1 };
  return {
    ...emptySlice([{ scope: "catalog", id: basis.work, revision: basis.catalog }]),
    catalog: { work: basis.work, revision: basis.catalog, fields: [], queries: [],
      items: items.map(({item}) => ({ id: item, format: basis.format, identity: [] })) },
    policy: { revision: "default", profiles: items.map(({item}) => ({ item, profile })),
      assistance: { mode: "off" }, maxInspections: 8, maxAttempts: 8, maxBatch: 100,
      maxPlans: 8, maxWaitMs: 5000, sequenceRules: [{ format: basis.format, playback: "gap-free" }] },
    claims: items.map(({ item, active, owners }) => active === "unverified" ? { item, active, owners } : { item, owners }),
    versions: items.flatMap(({ active }) => active && active !== "unverified" ? [active] : []),
    demands: items.map(({ item }) => ({ item, id: "d:" + item, actor: "a", generation: 1,
      purpose: "library", source: "direct", state: "wanted" })),
  };
}
const existing: Item = { item: "a", active: copy("a","bronze"), owners: [] };

test("An unknown page gets a lookup, with a durable reason for every matched and unmatched listing", () => {
  const page = { id: "p", revision: "1", listings: [listing("a"), listing("b")] } as const;
  const s = emptySlice([{ scope: "batch", id: page.id, revision: page.revision }]);
  const decision = step(s, { id: page.id, at, event: { kind: "arrived", page } });
  expect(decision.effects.map(i => i.action)).toEqual([{ kind: "lookup", page: "p" }]);
  const next = apply(s, decision);
  expect(next.pages).toEqual([page]);
  expect(next.acquisitions).toEqual([]);
  const references = (matches: { work: string, listings: string[] }[], page = "p") =>
    step(next, reply(next.intents[0]!.id, { kind: "references", page, matches }));
  const mixed = references([{ work: "W", listings: ["a"] }]);
  expect(mixed.reasons).toEqual([
    { subject: "a", reason: "matched", evidence: ["W"] },
    { subject: "b", reason: "unmatched", evidence: [] },
  ]);
  const empty = references([]);
  expect(empty.reasons.map(r => r.reason)).toEqual(["unmatched", "unmatched"]);
  expect(apply(next, empty).receipts).toHaveLength(1);
  expect(empty.effects).toEqual([]);
  expect(() => references([], "other")).toThrow();
  for (const ref of [{ work: "a", listings: ["elsewhere"] }, { work: "", listings: ["a"] }, { work: "a", listings: [] }])
    expect(() => references([ref])).toThrow();
});

test("One reading can improve an item, supply another and leave a third alone", () => {
  const s = state(existing, { item:"b", active:null, owners:[] }, { item:"c", active:copy("c","gold"), owners:[] });
  const prospects = ["c", "a", "b"].map(item => candidate(item, "silver"));
  const event = input(...prospects);
  const decision = step(s, event);
  const assignments = apply(s, decision).assignments;
  expect(assignments).toEqual([{ item:"a", reason:"upgrade", key }, { item:"b", reason:"initial", key }]);
  expect(decision.reasons.map(r => [r.subject, r.reason])).toEqual([["a", "upgrade"], ["b", "initial"], ["c", "not-better"]]);
  expect(decision.effects).toEqual([]);
  const reversed = { ...s, claims: [...s.claims!].reverse() };
  expect(apply(reversed, step(reversed, input(...prospects.reverse()))).assignments).toEqual(assignments);
});

test("Changing policy reverses the decision before a job exists", () => {
  const s = state(existing);
  const incoming = input(candidate("a","silver"));
  expect(step(s, incoming).reasons[0]?.reason).toBe("upgrade");
  const profile = s.policy.profiles[0]!.profile;
  for (const adjustment of [{ tiers:[...profile.tiers].reverse() }, { minimumGain:2 }, { exclude:quality("silver") }]) {
    const policy = { ...s.policy, profiles: [{ item:"a", profile:{ ...profile, ...adjustment } }] };
    expect(step({ ...s, policy }, incoming).reasons[0]?.reason).toBe("not-better");
  }
  for (const name of ["bronze", "unknown"])
    expect(step(s, input(candidate("a",name))).reasons[0]?.reason).toBe("not-better");
  expect(step(state({ ...existing, active:"unverified" }), incoming).reasons[0]?.reason).toBe("unverified");
  expect(step(state({ ...existing, active:copy("a","unknown") }), incoming).reasons[0]?.reason).toBe("not-better");
});

test("An ordered family can extend its playable prefix without a named format", () => {
  const active: Version = { ...copy("a","gold"), content: { kind:"parts", group:"recording",
    parts:[{ position:1, content:[published] }], end:{ kind:"open" }, availability:"best-effort" } };
  const s = state({ ...existing, active });
  const next = (position:number, group="recording") => input({ ...candidate("a","gold"), coverage:{
    kind:"parts", group, end:{ kind:"open" }, parts:[{ position, content:"advertised" }],
  } });
  expect(step(s,next(1)).reasons[0]?.reason).toBe("not-better");
  expect(step(s,next(2,"other recording")).reasons[0]?.reason).toBe("not-better");
  expect(step(s,next(2)).reasons[0]?.reason).toBe("upgrade");
  expect(step(s,next(3)).reasons[0]?.reason).toBe("upgrade");
});

test("an ordered incumbent admits better whole and same-group replacements before an acquisition exists", () => {
  const edition = [["key17","edition"]] as const;
  const proposal = (name:string) => ({...candidate("a",name),edition});
  const active: Version = { ...copy("a","silver"), edition, content: { kind:"parts", group:"g17",
    parts:[{position:1,content:[published]},{position:2,content:[published]}],
    end:{kind:"open"}, availability:"best-effort" } };
  const s = state({ ...existing, active });
  const offered = (name:string,group="g17") => input({ ...proposal(name), coverage:{
    kind:"parts", group, end:{kind:"open"},
    parts:[{position:1,content:"advertised"},{position:2,content:"advertised"}],
  } });
  expect(step(s,input(proposal("gold"))).reasons[0]?.reason).toBe("upgrade");
  expect(step(s,offered("gold")).reasons[0]?.reason).toBe("upgrade");
  for(const stale of [offered("gold","other"),offered("silver"),offered("bronze"),input(proposal("bronze"))])
    expect(step(s,stale).reasons[0]?.reason).toBe("not-better");
});

test("Delivery decisions preserve the owner, duplicates, eligibility dates and stale catalog guards", () => {
  const owner = { owner:"7", busy:false, pendingAfterDelivery:100, delivered:false };
  const incoming = input(candidate("a","gold"));
  const assigned = (flags:Partial<typeof owner>) => state({ ...existing, owners:[{ ...owner, ...flags }] });
  const s = assigned({});
  expect(apply(s, step(s,incoming)).assignments).toEqual([{ item:"a", reason:"upgrade", owner:"7", key }]);
  expect(step(assigned({ busy:true }),incoming).reasons[0]?.reason).toBe("busy");
  expect(step(assigned({ pendingAfterDelivery:101 }),incoming).reasons[0]?.reason).toBe("capacity");
  expect(step(assigned({ delivered:true, busy:true }),incoming).reasons[0]?.reason).toBe("duplicate");
  for (const date of [{ unknownEligibility:true as const }, { eligibleAt:"2026-01-03T00:00:00.000Z" }]) {
    const catalog = { ...s.catalog, items:[{ ...s.catalog.items[0]!, ...date }] };
    expect(step({ ...s, catalog },incoming).reasons[0]?.reason).toBe("ineligible");
  }
  expect(step({ ...s, catalog:{ ...s.catalog, revision:"other" } },incoming).reasons[0]?.reason).toBe("stale");
});

test("Leads, alternatives and conflicts are retained without granting work", () => {
  const row = input().event.reading.results[0];
  const cites = candidate("a","gold").cites;
  const reading = { ...input().event.reading, results: [{ ...row,
    leads:[{ item:"a", basis:"collection", cites }],
    prospects:[candidate("b", "silver")], conflicts:[{ item:"b", reason:"wrong-identity", cites }],
    unresolved:[{ reason:"ambiguous-number", alternatives:[candidate("c","silver")], cites }],
  }] } as const;
  const s = state(...["a","b","c"].map(item=>({ item, active:null, owners:[] })));
  const d = step(s,{ ...input(), event:{ kind:"batch", input:batch, reading } });
  expect(d.reasons.map(r=>r.reason)).toEqual(["unresolved","unresolved","unresolved"]);
  expect(apply(s,d).readings).toEqual([reading]);
  expect(d.changes.some(c => c.kind === "assign" || c.kind === "set-acquisition")).toBe(false);
});

test("A reading can be reused across deliveries only with the same evidence and interpretation", () => {
  const s = state(existing);
  const raw = { id:"raw", at, event:{ kind:"batch", input:batch } } as const;
  const read = step(s, raw);
  expect(read.effects.map(e=>e.action)).toEqual([{ kind:"read-listings", key }]);
  const next = apply(s,read);
  const saved = input(candidate("a","silver")).event.reading;
  const replied = step(next, reply(read.effects[0]!.id, { kind:"listings-read", value:saved }));
  expect(replied.reasons[0]?.reason).toBe("upgrade");
  const cached = apply(next,replied);
  const changed = (changes: Partial<BatchKey>) =>
    ({ ...raw, event:{ ...raw.event, input:{ ...batch, key:{ ...key, ...changes } } } });
  expect(step(cached, changed({ batch:"second" })).effects).toEqual([]);
  for (const change of [{ revision:"2" }, { schema:"2" }]) {
    const invalid = changed(change);
    expect(step(cached, invalid).effects[0]?.action.kind).toBe("read-listings");
    expect(() => step(s, { ...invalid, event:{ ...invalid.event, reading:saved } })).toThrow();
  }
  expect(() => step(s, { ...raw, event:{ ...raw.event, reading:{ ...saved, results:[{ ...saved.results[0], listing:"another" }] } } })).toThrow();
});

test("An empty scope cannot claim a release and irrelevant retained rows cannot suppress a due search", () => {
  const s = state({ ...existing, active:null });
  for (const facts of [{ ...s, demands:[] }, { ...s, claims:[] }, { ...s, claims:undefined }]) {
    const decision = step(facts, input(candidate("a","gold")));
    expect(decision.effects).toEqual([]);
    expect(decision.changes.some(c => c.kind === "assign" || c.kind === "set-acquisition")).toBe(false);
  }
  const search = { endpoint:"p", query:"a", items:["a"], status:"due" } as const;
  const owner = { ...s, claims:[], searches:[search] };
  expect(step(owner, input()).effects[0]?.action).toEqual({ kind:"search", endpoint:"p", query:"a", items:["a"] });
});

test("Local repair requires a missing view, verified source, continued demand and exclusive ownership", () => {
  const view: ViewObservation = { target:"a", revision:"v", mount:"verified", content:"present",
    view:"missing", wanted:true, blocked:false };
  const s = emptySlice([{ scope:"publication", id:view.target, revision:view.revision }]);
  const observe = (patch: Partial<ViewObservation>) => step(s,
    { id:"observe", at, event:{ kind:"view-observed", ...view, ...patch } });
  for (const patch of [{ mount:"unavailable" }, { content:"unknown" }, { content:"missing" }, { wanted:false },
    { blocked:true }, { view:"present" }, { view:"unknown" }, { view:"conflict" }] as const)
    expect(observe(patch).effects).toEqual([]);
  const grant = observe({});
  expect(grant.effects[0]?.action).toEqual({ kind:"repair-view", target:"a", revision:"v" });
  const pending = apply(s, grant);
  const receipt = reply(grant.effects[0]!.id, { kind:"view-repaired", target:"a", revision:"v" });
  expect(() => step({ ...pending, views:[{ ...view, revision:"changed" }] }, receipt)).toThrow();
  const next = apply(pending, step(pending, receipt));
  expect(next.views).toEqual([{ ...view, view:"present" }]);
  expect(next.acquisitions).toEqual([]);
  expect(step(next, receipt).reasons[0]?.reason).toBe("stale");
});
