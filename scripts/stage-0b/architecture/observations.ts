// Assertions for the isolated server/worker driver. Capture values before
// serialization. The stage-0B controls exercise the assertions only.
import assert from "node:assert/strict";
import type { Decision } from "@podible/engine/values/engine";
import type { Profile, Terms } from "../../../docs/engine-contract/evidence";

export function assertData(value: unknown, stack = new Set<object>()) {
  if (value === null || typeof value === "string" || typeof value === "boolean" || Number.isFinite(value)) return;
  assert(typeof value === "object", "non-data value at decision boundary");
  const prototype = Object.getPrototypeOf(value);
  const array = Array.isArray(value);
  assert(array ? prototype === Array.prototype : prototype === null || prototype === Object.prototype,
    "instance at decision boundary");
  assert(!stack.has(value), "cycle at decision boundary");
  stack.add(value);
  const keys = Reflect.ownKeys(value);
  if (array) assert.equal(keys.length, value.length + 1, "array has holes or extra keys");
  for (const key of keys) {
    if (array && key === "length") continue;
    const field = Object.getOwnPropertyDescriptor(value, key)!;
    assert(typeof key === "string" && field.enumerable && "value" in field, "hidden or computed property");
    if (array) assert(Number.isInteger(+key) && String(+key) === key && +key >= 0 && +key < value.length);
    assertData(field.value, stack);
  }
  stack.delete(value);
}

// One two-offer fixture per format. Capture at the first decision to fetch
// a file list, before the host starts reading any newly discovered files.
type Selection = {
  snapshot: string;                // identity of the saved evidence before policy changes
  process: number;
  loadedReaders: string[];
  format: string;
  profile: Profile;
  rejected: string[];
  rawOffers: string[];
  savedProspects: string[];
  offerTerms: { A: Terms; B: Terms };
  hooks: string[];                 // all reader, model and family calls after the checkpoint
  decision: Pick<Decision, "effects">;
  dispatched: string[];            // actual release IDs passed to the metadata client
};

type Replays = Record<"original" | "unplugged" | "reversed" | "renamed" | "permuted" | "excluded", Selection>;

export function assertSelection(runs: Replays) {
  const base = runs.original;
  assert(base.snapshot && base.format && base.loadedReaders.length, "missing original checkpoint or readers");
  assert(runs.renamed.format && runs.renamed.format !== base.format, "format was never renamed");
  const reverse = { ...base.profile, tiers: [...base.profile.tiers].reverse() };
  for (const variant of ["original", "unplugged", "reversed", "renamed", "permuted", "excluded"] as const) {
    const run = runs[variant];
    const winner = variant === "reversed" ? "B" : "A";
    assertData(run);
    assert(Number.isSafeInteger(run.process) && run.process > 0, "missing process identity");
    assert.equal(run.snapshot, base.snapshot, "saved evidence changed");
    if (variant !== "original") {
      assert.notEqual(run.process, base.process, "must restart before replay");
      assert.deepEqual(run.loadedReaders, [], "concrete readers still loaded");
    }
    if (variant !== "renamed") assert.equal(run.format, base.format, "unexpected format change");
    const reversed = variant === "reversed" || variant === "excluded";
    assert.deepEqual(run.profile, reversed ? reverse : base.profile, "wrong profile for variation");
    assert.deepEqual(run.offerTerms, base.offerTerms, "saved release terms changed");
    const tier = (terms: Terms) => run.profile.tiers.findIndex(row =>
      row.every(([field, value]) => terms.some(([k, v]) => k === field && v === value)));
    const a = tier(run.offerTerms.A), b = tier(run.offerTerms.B);
    assert(a >= 0 && b >= 0 && (reversed ? b < a : a < b), "expected distinct ordered tiers for both offers");
    assert.deepEqual(run.rejected, variant === "excluded" ? ["B"] : [], "incorrect rejection set");
    assert.deepEqual(run.rawOffers, variant === "permuted" ? ["B", "A"] : ["A", "B"], "provider dropped or reordered a release");
    assert.deepEqual([...run.savedProspects].sort(), ["A", "B"], "reader dropped an alternative");
    assert.deepEqual(run.hooks, [], "called executable policy after interpretation");
    assert.deepEqual(run.decision.effects.map(e => e.action.kind === "get-file-list" ? e.action.release : e.action.kind),
      [winner], "wrong next action");
    assert.deepEqual(run.dispatched, [winner], "dispatch disagrees with the decision");
    if (variant === "unplugged" || variant === "renamed" || variant === "permuted")
      assert.deepEqual(run.decision, runs.original.decision, "decision changed on replay");
  }
}

// Trace the same isolated server build with model clients trapped from startup.
// Entry points are actual loaded implementation paths, not names supplied by
// the registration. External clients can differ across media.
type Journey = {
  core: Record<"dispatcher" | "worker" | "step" | "store", string>;
  jobs: string[];
  mode: string;
  modelCalls: string[];
  actions: string[];
  provenVersion: string;
  playableVersion: string;
};

export function assertSharedHost(runs: Record<"audiobook" | "ebook" | "movie" | "tv" | "album", Journey>) {
  const base = runs.audiobook;
  for (const role of ["dispatcher", "worker", "step", "store"] as const)
    assert(base.core[role], "missing implementation path");
  assert(base.jobs.length, "missing job registry");
  for (const format of ["audiobook", "ebook", "movie", "tv", "album"] as const) {
    const run = runs[format];
    assert.deepEqual(run.core, base.core, "alternate runtime");
    assert.deepEqual([...run.jobs].sort(), [...base.jobs].sort(), "special job registration");
    assert.equal(run.mode, "off");
    assert.deepEqual(run.modelCalls, [], "model called while disabled");
    assert(!run.actions.includes("assist"), "disabled model work scheduled");
    let previous = -1;
    for (const kind of ["read-listings", "get-file-list", "read-files", "add", "inspect", "read-files", "publish"]) {
      previous = run.actions.indexOf(kind, previous + 1);
      assert(previous >= 0, "missing or misplaced production action " + kind);
    }
    assert(run.provenVersion && run.playableVersion === run.provenVersion, "wrong version available");
  }
}

// Use the same route and an equivalent isolated database on both sides.
// Effects include lifecycle writes observed at SQLite as well as external calls.
type Route = { stepAttempts: number; effects: string[] };
export function assertStopped(normal: Route, stopped: Route) {
  assert(normal.stepAttempts > 0 && normal.effects.length > 0, "inactive control route");
  assert(stopped.stepAttempts > 0, "route never reached the disabled step");
  assert.deepEqual(stopped.effects, [], "decision bypass while stopped");
}

// Record ordered milestones from the harness. Keep optional work blocked
// until the eligible add has arrived, with a separate watchdog for deadlock.
export function assertPromptEpisode(events: string[]) {
  assert.deepEqual(events, ["model-held", "poll-held", "received", "client-accepted",
    "release-barriers", "redelivered", "drained"], "episode delayed, lost or added twice");
}
