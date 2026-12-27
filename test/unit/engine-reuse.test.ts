import { expect, test } from "bun:test";
import { apply, emptySlice, step } from "@podible/engine/step";
import type { Action, Event, Facts, Receipt, ReuseManifest, ReuseRequest, Slice, Transfer, Version } from "@podible/engine/values/engine";
import type { BatchKey, ListingReading, Prospect, Some } from "@podible/engine/values/evidence";

const at = "2026-01-02T03:04:05Z";
const base = emptySlice([{ scope: "owners", id: "work", revision: "1" }]);
const policy = { minReuseRatio: 0.8, maxExtraDownloadBytes: 12 };
const key: BatchKey = { work: "work", catalog: "catalog", format: "opaque", schema: "1",
  reader: "reader", kind: "listings", batch: "batch", revision: "r1" };
const observed = (release: string) => ({ index: 0, file: release, revision: "snapshot", role: "primary",
  reading: { input: { ...key, kind: "files", release, stage: "observed" }, assistance: { kind: "off" } },
  bundle: "bundle", inspection: "check" } as const);
function active(item: string): Version {
  return { item, id: "active-" + item, status: "active", quality: [["tier", "higher"]], edition: [["variant", "first"]],
    content: { kind: "whole", content: [observed("source-" + item)] } };
}
type Row = { id: string, provider: string, size?: number, items?: string[], variant?: string, tier?: string, ambiguous?: boolean };
function listings(...rows: Some<Row>): Slice {
  const items = ["a", "b"];
  const reads = rows.map((row): ListingReading["results"][number] => ({
    listing: row.id, unresolved: [], leads: [], conflicts: row.ambiguous ? [{ reason: "ambiguous-number",
      cites: [{ kind: "label", field: "number", listing: row.id }] }] : [],
    prospects: (row.items ?? ["a"]).map((item): Prospect => ({
      id: row.id + item, item, edition: [["variant", row.variant ?? "first"]], quality: [["tier", row.tier ?? "higher"]],
      observed: [], coverage: { kind: "whole", content: "advertised" },
      cites: [{ kind: "label", field: "id", listing: row.id }],
    })),
  }));
  const offers = rows.map(r => ({ id: r.id, source: { source: r.provider, externalId: r.id, revision: "rev-" + r.id },
    bytes: r.size ?? 100 }));
  return { ...base, catalog: { work: key.work, revision: key.catalog, fields: [], queries: [],
    items: items.map(id => ({ id, format: key.format, identity: [] })) },
    policy: { revision: "p", profiles: [], assistance: { mode: "off" }, sequenceRules: [], maxWaitMs: 1,
      maxPlans: 2, maxAttempts: 3, maxInspections: 3, maxBatch: 20 },
    demands: items.map(item => ({ id: item, item, purpose: "library", state: "wanted", source: "local", actor: "u", generation: 1 })),
    versions: items.map(active), files: items.map(item => ({ id: "source-" + item, bytes: 100, device: "drive",
      pathRef: item, revision: "snapshot" })),
    readings: [{ key: { input: key, assistance: { kind: "off" } }, results: [reads[0]!, ...reads.slice(1)] }],
    batches: [{ key, listings: [offers[0]!, ...offers.slice(1)] }] };
}
const candidates = { kind: "reuse-candidates", keys: [key], policy, known: [
  { release: "source-a", selected: true, provider: "alpha", identity: "original" },
  { release: "source-b", selected: true, provider: "beta" },
  { release: "mirror", identity: "original" }, { release: "blocked", blocked: true },
  { release: "registered", registered: true },
] } satisfies Event;

function decide(s: Facts, event: Event) {
  const input = { id: "turn-" + s.intents.length, event, at };
  const before = structuredClone(s), d = step(s, input);
  expect(step(before, input)).toEqual(d);
  const state = apply(s, d);
  expect(before).toEqual(s);
  return { ...d, state, action: d.effects[0]?.action };
}
function queue(s: Facts, event: Event = candidates) {
  const result = decide(s, event);
  expect(result.effects).toEqual([]);
  return result.changes.flatMap(c => c.kind === "queue-reuse" ? [c.release] : []);
}

test("saved alternatives use active item evidence, prefer the closest sizes and bound inspections per source", () => {
  const state = listings({ id: "same", provider: "alpha" }, { id: "first", provider: "beta", size: 101 },
    { id: "winner", provider: "beta", tier: "lower" }, { id: "different", provider: "other", tier: "lower", size: 101 }, { id: "zz-tie", provider: "beta" },
    { id: "other-item", provider: "alpha", items: ["b"] }, { id: "mirror", provider: "another" },
    { id: "blocked", provider: "other" }, { id: "registered", provider: "other" },
    { id: "unsupported", provider: "other", ambiguous: true }, { id: "wrong", provider: "other", variant: "second" },
    { id: "large", provider: "other", size: 113 });
  expect(queue(state)).toEqual(["other-item", "winner"]);
  const next = decide(state, candidates).state;
  expect(next.reuseCandidates).toContainEqual({ release: "winner", key, revision: "rev-winner",
    items: ["a"], versions: ["active-a"], origins: ["source-a"] });
  expect(queue(next)).toEqual([]);
  expect(queue(state, { ...candidates, limit: 1 })).toEqual(["other-item"]);
  expect(queue({ ...state, assignments: [{ key, item: "a", reason: "upgrade" }] })).toEqual(["other-item"]);
  expect(queue({ ...state, demands: [] })).toEqual([]);
  expect(queue({ ...state, versions: [] })).toEqual([]);
  expect(queue({ ...state, files: state.files.map(f => ({ ...f, revision: "changed" })) })).toEqual([]);
  expect(queue({ ...state, catalog: { ...state.catalog, revision: "changed" } })).toEqual([]);
  expect(queue({ ...state, policy: { ...state.policy, maxInspections: 0 } })).toEqual([]);
  expect(queue({ ...state, readings: [] })).toEqual([]);
});

test("pack reuse counts shared files once, applies both byte limits, and retains every matched item", () => {
  const ambiguous = listings({ id: "pair", provider: "gamma", items: ["a", "b"], size: 200 });
  expect(queue(ambiguous)).toEqual([]);
  expect(queue({ ...ambiguous, files: ambiguous.files.map((f, i) => ({ ...f, bytes: 99 + 2 * i })) })).toEqual(["pair"]);
  const state = listings({ id: "pair", provider: "gamma", items: ["a", "b"], size: 110 });
  expect(queue(state)).toEqual([]);
  state.versions = state.versions.map(v => ({ ...v, content: state.versions[0]!.content }));
  const next = decide(state, candidates).state;
  expect(next.reuseCandidates?.[0]).toMatchObject({ items: ["a", "b"], versions: ["active-a", "active-b"] });
  expect(queue(state, { ...candidates, policy: { ...policy, minReuseRatio: 0.95 } })).toEqual([]);
  expect(queue(state, { ...candidates, policy: { ...policy, maxExtraDownloadBytes: 9 } })).toEqual([]);
});

const source = { file: "library-file", revision: "inode:1", bytes: 100, name: "old", items: ["a"] };
const request: ReuseRequest = { release: "sibling", revision: "offer-rev", wanted: true, blocked: false,
  registered: false, items: ["a"], policy, placement: { client: "client", device: "drive", root: "private", target: "destination" },
  identity: "native", sources: [source] };
const member = { index: 0, bytes: 100, name: "new", role: "content" } as const;
const manifest: ReuseManifest = { kind: "reuse-manifest", identity: "native", blocked: false,
  registered: false, members: [member] };
function start(overrides: Partial<ReuseRequest> = {}) {
  return decide(base, { kind: "reuse", request: { ...request, ...overrides } });
}
function reply(s: Facts, result: Receipt["result"], intent = s.intents.at(-1)!.id) {
  return decide(s, { kind: "receipt", receipt: { intent, at, result } });
}
function registered(add: Extract<Action, { kind: "reuse-add" }>): Transfer {
  return { id: "torrent:1", identity: add.identity, release: add.release, placement: add.placement, authority: "managed",
    bindings: add.bindings, protection: add.access, state: "seeding", members: [{ index: 0, complete: true }],
    obligation: "open", seededSeconds: 0 };
}

test("a lost optimistic add response reconciles once and confirms only the original registration and bindings", () => {
  const inspection = start();
  expect(inspection.action).toEqual({ kind: "reuse-metadata", release: "sibling", revision: "offer-rev" });
  const added = reply(inspection.state, manifest);
  expect(added.action).toEqual({ kind: "reuse-add", release: "sibling", placement: request.placement,
    identity: "native", access: "read-only", extraBytes: 0, bindings: [{ index: 0, file: source.file, revision: source.revision }] });
  if (added.action?.kind !== "reuse-add") throw Error("expected add");
  const unknown = { kind: "unknown", reason: "uncertain-effect" } as const;
  const reconciled = reply(added.state, unknown);
  expect(reconciled.action).toMatchObject({ kind: "reuse-reconcile", original: added.effects[0]!.id, identity: "native" });
  const transfer = registered(added.action);
  const done = reply(reconciled.state, { kind: "transfer", value: transfer });
  expect(done.effects).toEqual([]);
  expect(done.state.transfers).toEqual([transfer]);
  for (const rows of [done.state.versions, done.state.publications, done.state.acquisitions, done.state.notices])
    expect(rows).toEqual([]);
  expect(reply(done.state, unknown).changes).toEqual([]);
  expect(reply(reconciled.state, unknown).effects).toEqual([]);
  expect(decide(done.state, { kind: "reuse", request }).effects).toEqual([]);
  for (const bad of [{ state: "receiving" }, { members: [{ index: 0, complete: false }] }, { identity: "other" }, { release: "other" }, { protection: "unverified" }, { authority: "external" },
    { placement: { ...request.placement, root: "wrong" } }, { bindings: [{ ...transfer.bindings[0]!, revision: "stale" }] }] as const) {
    const refused = reply(reconciled.state, { kind: "transfer", value: { ...transfer, ...bad } });
    expect(refused.state.transfers).toEqual([]);
    expect(refused.effects).toEqual([]);
  }
});

test("stale, blocked, duplicate and ambiguous reuse cannot authorize a new transfer or a download fallback", () => {
  for (const bad of [{ wanted: false }, { blocked: true }, { registered: true }, { sources: [] },
    { bytes: 200 }, { sources: [{ ...source, blocked: true }] }, { sources: [{ ...source, items: ["b"] }] },
    { policy: { ...policy, maxInspections: 1 }, inspected: 1 }]) {
    expect(start(bad).changes).toEqual([]);
    expect(start(bad).effects).toEqual([]);
  }
  const { state } = start();
  expect(reply({ ...state, guards: [{ scope: "owners", id: "work", revision: "2" }] }, manifest).changes).toEqual([]);
  expect(reply({ ...state, reuse: [{ ...request, revision: "changed" }] }, manifest).effects).toEqual([]);
  for (const mismatch of [{ blocked: true }, { registered: true }, { identity: "other" },
    { members: [{ ...member, items: ["b"] }] }, { members: [{ ...member, bytes: 99 }] },
    { members: [member, { ...member, index: 1 }] }])
    expect(reply(state, { ...manifest, ...mismatch }).effects).toEqual([]);
  const two = start({ sources: [source, { ...source, name: "newer", file: "second" }] }).state;
  expect(reply(two, manifest).reasons[0]?.reason).toBe("ambiguous");
  expect(reply(two, { ...manifest, members: [{ ...member, name: "newer" }] }).action)
    .toMatchObject({ bindings: [{ index: 0, file: "second" }] });
  const add = reply(state, manifest).state;
  expect(reply(add, { kind: "invalid", reason: "reuse-mismatch" }).effects).toEqual([]);
});

test("partial layouts require isolated writes and a hard cap covering the union of touched pieces", () => {
  const partial: ReuseManifest = { ...manifest, pieceLength: 8, members: [member,
    { ...member, role: "sidecar", index: 1, bytes: 2 }, { ...member, role: "sidecar", index: 2, bytes: 2 }] };
  const preview = (changes: Partial<ReuseRequest["policy"]>) =>
    reply(start({ policy: { ...policy, isolatedWrites: true, ...changes } }).state, partial);
  expect(preview({ isolatedWrites: false }).effects).toEqual([]);
  expect(preview({ maxExtraDownloadBytes: 7 }).effects).toEqual([]);
  expect(preview({ minReuseRatio: 1 }).effects).toEqual([]);
  expect(preview({ maxExtraDownloadBytes: 8 }).action).toMatchObject({
    kind: "reuse-add", access: "isolated-writes", extraBytes: 8, bindings: [{ index: 0, file: source.file }] });
  expect(reply(start({ policy: { ...policy, isolatedWrites: true } }).state, { ...partial, pieceLength: undefined })
    .effects).toEqual([]);
});
