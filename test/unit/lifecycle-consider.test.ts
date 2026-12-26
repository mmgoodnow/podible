import { expect, test } from "bun:test";
import { step } from "@podible/engine/step";
import type { FeedInput, FeedState, VerifiedMember, Version } from "@podible/engine/values/engine";
import type { Prospect, Terms } from "@podible/engine/values/evidence";
import { mentionedItems } from "../../src/media/lifecycle-matching";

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
function input(...prospects: Prospect[]): FeedInput {
  return { id: "arrival", at, event: { kind: "consider", reading: {
    key: { input: { ...basis, kind: "listings", batch: "arrival", revision: "1" }, assistance: { kind: "off" } },
    results: [{ listing: "release", prospects, leads: [], unresolved: [], conflicts: [] }],
  } } };
}
type Item = FeedState["items"][number];
function state(...items: Item[]): FeedState {
  const profile = { tiers: [quality("gold"),quality("silver"),quality("bronze")], prefer: [], exclude: [], minimumGain: 1 };
  return {
    catalog: { work: basis.work, revision: basis.catalog, fields: [], queries: [],
      items: items.map(({item}) => ({ id: item, format: basis.format, identity: [] })) },
    policy: { revision: "default", profiles: items.map(({item}) => ({ item, profile })),
      assistance: { mode: "off" }, maxInspections: 8, maxAttempts: 8, maxBatch: 100,
      maxPlans: 8, maxWaitMs: 5000, sequenceRules: [{format: basis.format, playback: "gap-free"}] },
    items,
  };
}
const existing: Item = { item: "a", active: copy("a","bronze"), owners: [] };

test("A single discovery reading can improve one item, supply another and leave a third copy alone", () => {
  const s = state(existing, {item:"b", active:null, owners:[]}, {item:"c", active:copy("c","gold"), owners:[]});
  const event = input(...["c", "a", "b"].map(item => candidate(item, "silver")));
  expect([...mentionedItems(event.event.reading)]).toEqual(["c", "a", "b"]);
  expect(step(s, event).changes).toEqual([
    {item:"a",kind:"open",reason:"upgrade"},
    {item:"b",kind:"open",reason:"initial"},
    {item:"c",kind:"ignore",reason:"not-better"},
  ]);
  const permuted = { ...s, items: [...s.items].reverse() };
  expect(step(permuted, input(...[...event.event.reading.results[0].prospects].reverse()))).toEqual(step(s, event));
});

test("Changing policy reverses the decision before a job exists", () => {
  const s = state(existing);
  const incoming = input(candidate("a","silver"));
  expect(step(s, incoming).changes[0]).toEqual({item:"a",kind:"open",reason:"upgrade"});
  const profile = s.policy.profiles[0]!.profile;
  for (const adjustment of [{tiers:[...profile.tiers].reverse()}, {minimumGain:2}, {exclude:quality("silver")}]) {
    const policy = { ...s.policy, profiles: [{ item:"a", profile:{ ...profile, ...adjustment } }] };
    expect(step({ ...s, policy },incoming).changes[0]).toEqual({item:"a",kind:"ignore",reason:"not-better"});
  }
  for (const name of ["bronze", "unknown"])
    expect(step(s,input(candidate("a",name))).changes[0]?.kind).toBe("ignore");
  expect(step(state({...existing,active:"unverified"}),incoming).changes[0]?.reason).toBe("unverified");
  expect(step(state({...existing,active:copy("a","unknown")}),incoming).changes[0]?.kind).toBe("ignore");
});

test("An ordered family can extend its playable prefix without a named format", () => {
  const active: Version = { ...copy("a","gold"), content: { kind:"parts", group:"recording",
    parts:[{position:1,content:[published]}], end:{kind:"open"}, availability:"best-effort" } };
  const s = state({ ...existing, active });
  const next = (position:number,group="recording") => input({ ...candidate("a","gold"), coverage:{
    kind:"parts", group, end:{kind:"open"}, parts:[{position,content:"advertised"}],
  } });
  expect(step(s,next(1)).changes[0]?.kind).toBe("ignore");
  expect(step(s,next(2,"other recording")).changes[0]?.kind).toBe("ignore");
  expect(step(s,next(2)).changes[0]?.kind).toBe("open");
  expect(step(s,next(3)).changes[0]?.kind).toBe("open");
});

test("Delivery decisions preserve the owner, duplicates, eligibility dates and stale catalog guards", () => {
  const owner = {job:7,busy:false,pendingAfterDelivery:100,delivered:false};
  const incoming = input(candidate("a","gold"));
  const assigned = (flags:Partial<typeof owner>) => state({...existing, owners:[{...owner,...flags}]});
  expect(step(assigned({}),incoming).changes).toEqual([{item:"a",kind:"deliver",reason:"upgrade",job:7}]);
  expect(step(assigned({busy:true}),incoming).changes[0]).toEqual({item:"a",kind:"retry",reason:"busy"});
  expect(step(assigned({pendingAfterDelivery:101}),incoming).changes[0]).toEqual({item:"a",kind:"retry",reason:"capacity"});
  expect(step(assigned({delivered:true,busy:true}),incoming).changes[0]).toEqual({item:"a",kind:"ignore",reason:"duplicate"});
  const s = state(existing);
  for (const date of [{unknownEligibility:true as const},{eligibleAt:"2026-01-03T00:00:00.000Z"}]) {
    const catalog = {...s.catalog,items:[{...s.catalog.items[0]!,...date}]};
    expect(step({...s,catalog},incoming).changes[0]?.reason).toBe("ineligible");
  }
  expect(step({...s,catalog:{...s.catalog,revision:"other"}},incoming).changes[0]?.reason).toBe("stale");
});

test("Association matching retains leads, alternatives and conflicts for the engine", () => {
  const row = input().event.reading.results[0];
  const cites = candidate("a","gold").cites;
  const reading = { ...input().event.reading, results: [{ ...row,
    leads:[{item:"a",basis:"collection",cites}],
    conflicts:[{item:"b",reason:"wrong-identity",cites}],
    unresolved:[{reason:"ambiguous-number",alternatives:[candidate("c","silver")],cites}],
  }] } as const;
  expect([...mentionedItems(reading)]).toEqual(["a","c","b"]);
  const s = state(...["a","b","c"].map(item=>({item, active:null, owners:[]})));
  expect(step(s,{...input(),event:{kind:"consider",reading}}).changes.map(c=>c.kind)).toEqual(["remember","remember","remember"]);
});
