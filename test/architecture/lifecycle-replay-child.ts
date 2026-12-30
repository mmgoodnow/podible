import assert from "node:assert/strict";
import type { Decision } from "@podible/engine/values/engine";
import type { Capture, ReplayInput, Variation } from "./lifecycle-replay";
import { assertData } from "../../scripts/stage-0b/architecture/observations";

const variant = process.argv[2] as Variation;
const hooks: string[] = [];
const readerModule = /\/(?:engine-readers\/|worker\/lifecycle\/readers\.)/;
const forbidden = (name: string): never => {
  hooks.push(name);
  throw Error("Unexpected replay dependency " + name);
};

// Install the trap before loading any production code. The process cannot
// quietly fall back to freshly interpreted evidence or a model.
Bun.plugin({
  name: "saved-evidence-only",
  setup(build) {
    if (variant !== "original") build.onLoad({ filter: readerModule }, ({ path }) => forbidden(path));
    build.onLoad({ filter: /\/node_modules\/(?:openai|@openai)\// }, ({ path }) => forbidden(path));
  },
});

const { restore, some } = await import("../../src/runtime/lifecycle-session");
const { execute } = await import("../../src/worker/lifecycle/effects");
const { step } = await import("@podible/engine/step");
const { id, turn, rows }: ReplayInput = JSON.parse(await Bun.stdin.text());
const snapshot = Bun.hash(JSON.stringify(rows.slice(0, turn + 1))).toString(16);
function before(index: number) {
  return restore(id, [...rows.slice(0, index), { ...rows[index], decision: null }]);
}
const session = before(turn);
const { discovery, state, input, setup } = session;
const event = input.event;
assert(event.kind === "receipt" && event.receipt.result.kind === "listings-read");
const reading = event.receipt.result.value;
const format = reading.key.input.format;
const [first, second] = discovery.listings;
assert(discovery.listings.length === 2 && first.id !== second.id);
function alias(value: string) {
  if (value === first.id) return "A";
  if (value === second.id) return "B";
  throw Error("Selection used an unknown release");
}

if (variant === "original") {
  // Prove that the original reader produces the persisted input. No reading
  // takes place in the decision or in any of the five isolated interventions.
  const { registrationFor } = await import("../../src/runtime/lifecycle-readers");
  const reader = registrationFor(format).reader;
  assert.deepEqual(reader.readListings({ catalog: setup.catalog, key: reading.key.input,
    listings: some(discovery.listings) }), reading);
  reader.readListings = () => forbidden("readListings");
  reader.readFiles = () => forbidden("readFiles");
}
if (variant === "permuted") {
  discovery.offers.reverse();
  discovery.listings.reverse();
  state.batches = state.batches.map(b => ({ ...b, listings: some([...b.listings].reverse()) }));
}
if (variant === "renamed") {
  const rename = { format: "opaque-format" };
  for (const item of state.catalog.items) item.format = rename.format;
  for (const batch of state.batches) batch.key.format = rename.format;
  for (const { action } of state.intents) if (action.kind === "read-listings") action.key.format = rename.format;
  for (const { result } of state.receipts) if (result.kind === "discovery")
    for (const batch of result.batches) batch.key.format = rename.format;
  for (const rule of state.policy.sequenceRules) if (rule.format === format) rule.format = rename.format;
  reading.key.input.format = rename.format;
}
if (variant === "reversed" || variant === "excluded") {
  state.policy.profiles = state.policy.profiles.map(({ item, profile }) =>
    ({ item, profile: { ...profile, tiers: [...profile.tiers].reverse() } }));
}
if (variant === "excluded") {
  const admission = state.admissions.find(a => a.release === second.id);
  assert(admission);
  admission.approval = "denied";
  // Even with assistance disabled, a previously saved model reading may
  // still exist. Give it only the denied release as a positive prospect.
  const favorable = structuredClone(reading);
  favorable.key.assistance = { kind: "used", model: { model: "fixture", prompt: "1", schema: "1" }, reply: "B" };
  for (const row of favorable.results) {
    if (row.listing !== second.id) row.prospects = [];
    for (const prospect of row.prospects) prospect.cites = [{ kind: "hint", id: "supports-B" }];
  }
  assert(favorable.results.some(r => r.prospects.length));
  state.readings = [...state.readings, favorable];
}

const decision = step(state, input);
assertData(decision);
if (variant === "original" || variant === "unplugged")
  assert.deepEqual(decision, JSON.parse(rows[turn].decision!), "First choice diverged from committed decision");
let replayed = 1;
if (variant === "unplugged") {
  for (let i = turn + 1; i < rows.length; i++) {
    const restored = before(i);
    const next = step(restored.state, restored.input);
    assertData(next);
    assert.deepEqual(next, JSON.parse(rows[i].decision!), "Unplugged replay diverged at turn " + i);
    replayed++;
  }
  const final = restore(id, rows);
  assert.equal(final.last?.effects.length, 0, "Journal stopped with an unobserved effect");
  assert(final.state.acquisitions.some(a => a.phase === "satisfied"), "Journal stopped before fulfillment");
  const actors = new Set(final.state.demands.filter(d => d.state === "wanted").map(d => d.actor));
  for (const demand of final.state.demands.filter(d => d.state === "wanted")) {
    assert(final.state.versions.some(v => v.status === "active" && v.item === demand.item),
      "Journal stopped before activation");
  }
  for (const actor of actors) {
    const sent = final.state.receipts.filter(r => r.result.kind === "delivered" && r.result.notice.actor === actor);
    assert.equal(sent.length, 1, "Expected one delivered notice per requester");
  }
}

const [effect] = decision.effects;
assert(decision.effects.length === 1 && effect.action.kind === "get-file-list");
// Dispatch through the real adapter up to the provider boundary, stopping before
// external I/O. Capture the offer actually handed to the metadata client.
const dispatched: string[] = [];
const stop = Error("Metadata provider reached");
const unexpected = () => forbidden("non-metadata provider");
try {
  await execute(effect.action, session, {
    check() {}, blocked: unexpected, publish: unexpected, minimumFree: 0,
    io: { rootId: "books", root: "", search: unexpected,
      client: { id: "disabled", inspect: unexpected, ensureAdded: unexpected, resume: unexpected },
      async metainfo(offer) { dispatched.push(offer.key); throw stop; },
    },
  });
  throw Error("Did not hit metadata provider");
} catch (error) {
  if (error !== stop) throw error;
}
assert.deepEqual(dispatched, [effect.action.release]);
const rawOffers = discovery.offers.map(o => alias(o.key));
assert.deepEqual(state.batches.flatMap(b => b.listings.map(l => alias(l.id))), rawOffers);
assert.deepEqual(discovery.listings.map(l => alias(l.id)), rawOffers);
const profile = state.policy.profiles[0].profile;
for (const row of state.policy.profiles) assert.deepEqual(row.profile, profile);
// The assertion fixture calls the two actual IDs A and B. Normalize only that
// action field and the reversible format rename. Preserve every other field.
const comparable: Decision = JSON.parse(JSON.stringify(decision, (key, value) =>
  key === "format" && variant === "renamed" && value === "opaque-format" ? format :
  key === "release" ? alias(value) : value));
function offerTerms(listing: string) {
  const prospect = reading.results.find(row => row.listing === listing)?.prospects[0];
  assert(prospect, "missing saved prospect");
  return [...prospect.edition, ...prospect.quality];
}
const capture: Capture = {
  replayed, release: dispatched[0],
  observation: { snapshot, process: process.pid, format: state.catalog.items[0].format, profile,
    loadedReaders: Object.keys(require.cache).filter(p => readerModule.test(p)), hooks,
    rejected: state.admissions.filter(a => a.approval === "denied").map(a => alias(a.release)),
    offerTerms: { A: offerTerms(first.id), B: offerTerms(second.id) },
    rawOffers, savedProspects: reading.results.filter(r => r.prospects.length).map(r => alias(r.listing)),
    decision: comparable, dispatched: dispatched.map(alias) },
};
assertData(capture);
process.stdout.write(JSON.stringify(capture));
