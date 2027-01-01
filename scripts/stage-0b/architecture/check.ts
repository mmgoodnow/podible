import assert from "node:assert/strict";
import { dirname, join } from "node:path";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { applicationGraph } from "../../history/application-boundaries";
import { audit } from "../../history/writers";
import { assertData, assertPromptEpisode, assertSelection, assertSharedHost, assertStopped } from "./observations";
import { boundaries, inspect, obsolete, readerLoadingErrors } from "./structure";
import { checkDiscoveryControls } from "./discovery";
import { checkSchedulingControls } from "./scheduling";

function checkImports() {
  const root = mkdtempSync(join(tmpdir(), "podible-architecture-"));
  function write(file: string, text: string) {
    mkdirSync(dirname(join(root, file)), { recursive: true });
    writeFileSync(join(root, file), text);
  }
  try {
    const roots = { values: ["packages/data/"], readers: { books: ["packages/books/"] }, composition: ["server.ts"] };
    const check = () => boundaries(applicationGraph(root).edges, roots);
    write("server.ts", 'import "./packages/books/read";');
    write("packages/data/types.ts", "export type Item = string;");
    write("packages/engine/step.ts", 'export type { Item } from "../data/types";');
    write("packages/books/read.ts", 'export type { Item } from "../data/types";');
    assert.deepEqual(check(), []);
    const entry = "packages/books/read.ts", labels = "packages/books/labels.ts";
    const registered = { ...roots, readers: { books: [entry, labels] } };
    const loading = () => readerLoadingErrors(applicationGraph(root).runtime, registered);
    write(labels, 'export type Label = string; export const parse = () => "word";');
    write(entry, 'import type { Label } from "./labels";');
    assert.deepEqual(loading(), [entry + " must load " + labels]);
    write(entry, 'export { parse } from "./labels";');
    assert.deepEqual(loading(), []);
    write("server.ts", 'import "./packages/books/labels";');
    assert.deepEqual(loading(), ["composition must load " + entry]);
    write("server.ts", 'import "./packages/books/read";');
    write(entry, 'export type { Item } from "../data/types";');
    write("packages/engine/barrel.ts", 'export type { Item } from "../books/read";');
    write("packages/engine/step.ts", 'export type { Item } from "./barrel";');
    write("src/worker/shortcut.ts", 'import "../../packages/books/read";');
    write("packages/books/read.ts", 'import "bun:sqlite"; export type Item = string;');
    assert.deepEqual(check(), [
      "packages/books/read.ts -> bun:sqlite",
      "packages/engine/barrel.ts -> packages/books/read.ts",
      "src/worker/shortcut.ts -> packages/books/read.ts",
    ]);
    const helper = "packages/engine-readers/labels.ts";
    const shared = { ...roots, readers: { ...roots.readers, movies: ["packages/movies/"] },
      sharedReaders: { [helper]: ["movies"] } };
    write(helper, 'export const read = () => 1;');
    write("packages/movies/read.ts", 'import "../engine-readers/labels";');
    write("packages/books/read.ts", 'import "../engine-readers/labels";');
    const violations = boundaries(applicationGraph(root).edges, shared);
    assert(violations.includes("packages/books/read.ts -> " + helper));
    assert(!violations.some(v => v.startsWith("packages/movies/read.ts ->")));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

async function controls() {
  checkImports();
  checkDiscoveryControls();
  checkSchedulingControls();
  assert.deepEqual(obsolete(new Map([
    ["src/worker/book-selection.ts", ""],
    ["src/worker/copy.ts", "/* type AcquisitionPlan = {} */ export interface AcquisitionPlan {}"],
  ])), { modules: ["src/worker/book-selection.ts"], callbacks: ["src/worker/copy.ts AcquisitionPlan"] });
  const bypass = await audit(new Map([
    ["src/worker/shortcut.ts", 'db.run("UPDATE lifecycle_versions SET active = 1")'],
  ]));
  assert(bypass.some(c => c.id === "WR02" && !c.pass && c.detail.includes("shortcut.ts")));

  const guards = [{ scope: "item", id: "one", revision: "1" }] as const;
  const profile = { tiers: [[["quality", "high"]], [["quality", "low"]]], prefer: [], exclude: [] } as const;
  const reverse = { ...profile, tiers: [...profile.tiers].reverse() };
  const selection = (release: string) => ({
    offerTerms: { A: profile.tiers[0], B: profile.tiers[1] },
    profile, process: 2, format: "tv", loadedReaders: [], rejected: [],
    snapshot: "same-checkpoint", rawOffers: ["A", "B"], savedProspects: ["A", "B"], hooks: [] as string[],
    dispatched: [release], decision: {
      guards, changes: [], reasons: [], wakes: [],
      effects: [{ id: "inspect", guards, action: { kind: "get-file-list" as const, release, revision: "r1" } }],
    },
  });
  const runs = {
    original: { ...selection("A"), process: 1, loadedReaders: ["tv-reader"] }, unplugged: selection("A"),
    reversed: { ...selection("B"), profile: reverse }, renamed: { ...selection("A"), format: "opaque" },
    permuted: selection("A"), excluded: { ...selection("A"), profile: reverse, rejected: ["B"] },
  };
  runs.permuted.rawOffers.reverse();
  assertSelection(runs);
  assert.throws(() => assertSelection({ ...runs, original: {
    ...runs.original, offerTerms: { A: profile.tiers[0], B: profile.tiers[0] },
  } }), /distinct ordered tiers/);
  assert.throws(() => assertSelection({ ...runs, reversed: selection("A") }), /wrong profile/);
  assert.throws(() => assertSelection({ ...runs, reversed: { ...selection("A"), profile: reverse } }), /wrong next action/);
  assert.throws(() => assertSelection({ ...runs, excluded: runs.reversed }), /rejection set/);
  assert.throws(() => assertSelection({ ...runs, excluded: { ...runs.reversed, rejected: ["B"] } }), /wrong next action/);
  assert.throws(() => assertSelection({ ...runs, renamed: runs.unplugged }), /never renamed/);
  assert.throws(() => assertSelection({ ...runs, permuted: runs.unplugged }), /reordered/);
  assert.throws(() => assertSelection({ ...runs, unplugged: runs.original }), /must restart/);
  assert.throws(() => assertSelection({ ...runs, unplugged: { ...runs.unplugged, hooks: ["rank"] } }), /executable policy/);
  assert.throws(() => assertSelection({ ...runs, original: { ...runs.original, rawOffers: ["A"] } }), /provider dropped/);
  assert.throws(() => assertData({ evidence: [{ retry() {} }] }), /non-data/);
  assert.throws(() => assertData({ get run() { throw Error("must not invoke getter"); } }), /computed property/);

  const journey = {
    core: { dispatcher: "dispatcher", worker: "worker", step: "engine", store: "sqlite" },
    jobs: ["work"], mode: "off", modelCalls: [], provenVersion: "verified", playableVersion: "verified",
    actions: ["read-listings", "get-file-list", "read-files", "add", "inspect", "read-files", "publish"],
  };
  const shared = { audiobook: journey, ebook: journey, movie: journey, tv: journey, album: journey };
  assertSharedHost(shared);
  assert.throws(() => assertSharedHost({ ...shared, tv: { ...journey, modelCalls: ["rank"] } }), /model called/);
  assert.throws(() => assertSharedHost({ ...shared, movie: { ...journey, actions: [...journey.actions, "assist"] } }), /scheduled/);
  assert.throws(() => assertSharedHost({ ...shared, album: { ...journey, jobs: ["work", "ordered"] } }), /special job/);
  assert.throws(() => assertSharedHost({ ...shared, album: { ...journey, actions: ["publish"] } }), /missing or misplaced/);
  assert.throws(() => assertSharedHost({ ...shared,
    album: { ...journey, core: { ...journey.core, worker: "special" } },
  }), /alternate runtime/);

  const normal = { stepAttempts: 1, effects: ["add"] };
  assertStopped(normal, { stepAttempts: 1, effects: [] });
  assert.throws(() => assertStopped(normal, normal), /bypass/);
  assert.throws(() => assertStopped({ stepAttempts: 0, effects: [] }, normal), /inactive/);
  assert.throws(() => assertStopped(normal, { stepAttempts: 0, effects: [] }), /never reached/);
  const order = ["model-held", "poll-held", "received", "client-accepted", "release-barriers", "redelivered", "drained"];
  assertPromptEpisode(order);
  const delayed = [...order], duplicate = [...order];
  delayed.splice(3, 2, "release-barriers", "client-accepted");
  duplicate.splice(6, 0, "client-accepted");
  assert.throws(() => assertPromptEpisode(delayed), /delayed/);
  assert.throws(() => assertPromptEpisode(duplicate), /added twice/);
}

const args = process.argv.slice(2);
if (args.some(arg => !["--static-gate", "--verbose"].includes(arg))) throw Error("Expected --static-gate or --verbose");
process.chdir(join(import.meta.dir, "../../.."));
await controls();
const { scanned, writers, modules, callbacks, layers, violations, failures } = await inspect();
console.log("Architecture controls passed. Inspected", scanned, "modules and", writers, "writer rules.");
for (const [label, rows] of Object.entries({ "Old modules": modules, "Old declarations": callbacks,
  "Missing or invalid boundaries": layers, "Application violations": violations, "Writer failures": failures }))
  console.log([label, rows.length, ...(args.includes("--verbose") ? rows : rows.slice(0, 3))].join("  "));
const blocked = [modules, callbacks, layers, violations, failures].some(rows => rows.length);
console.log("Static boundaries", blocked ? "BLOCKED" : "clear");
console.log("This scan does not exercise the application. Run the separate Stage 1 demonstration.");
if (args.includes("--static-gate") && blocked) process.exitCode = 1;
