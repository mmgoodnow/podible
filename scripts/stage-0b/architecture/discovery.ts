import assert from "node:assert/strict";

type Graph = Map<string, Set<string>>;
const matching = "src/media/lifecycle-matching.ts";
const targets = "src/runtime/persistence/engine-feed-targets.ts";
const route = "src/runtime/persistence/engine-feed.ts";
const reservation = "src/runtime/persistence/engine-feed-storage.ts";
const binding = "src/worker/bindings/discovery.ts";
const admission = "src/db/lifecycle/admission-evidence.ts";
const journal = "packages/lifecycle/engine-journal.ts";
const step = "packages/engine/step.ts";
const host = "src/worker/lifecycle/host.ts";
const session = "src/worker/lifecycle/session.ts";
const privateDecisions = /^packages\/engine\/(?:consider|offer|receipts|apply)\.ts$/;
const ranking = /\/(?:quality|rankings|offer|consider|rules)\.ts$/;
// These helpers still have consumers in the old recovery and publication
// tests. A production import would bring back a second workflow.
const isolated = /^src\/worker\/(?:provider-step|publication-wait|video-maintenance|media-completion)\.ts$/;

// The existing graph includes type imports, re-exports and resolved relative
// paths. No helper, even an apparently innocuous barrel, can widen the
// matcher's input. The target lookup needs only identity and request tables.
export function discoveryViolations(files: Map<string, string>, edges: Graph) {
  const errors: string[] = [];
  const sources = new Bun.Transpiler({ loader: "ts", target: "bun" });
  const allowed = new Set(["bun:sqlite", "packages/database/index.ts", "packages/application/formats.ts"]);
  for (const file of [matching, targets, route, reservation, binding, admission, journal, step, host]) {
    if (!files.has(file)) errors.push("Missing discovery boundary " + file);
  }
  for (const [file, imports] of edges) for (const dep of imports) {
    if (file === matching || isolated.test(dep) || (file === targets && !allowed.has(dep)) ||
        (dep === reservation && file !== route) ||
        (dep === step && ![route, host, session].includes(file)) ||
        (privateDecisions.test(dep) && !file.startsWith("packages/engine/")) ||
        ([admission, reservation, binding, "src/worker/indexer-feeds.ts"].includes(file) && ranking.test(dep)))
      errors.push(file + " -> " + dep);
  }
  for (const dep of [matching, targets, reservation, step, journal])
    if (!edges.get(route)?.has(dep)) errors.push("Feed route disconnected from " + dep);

  // Compile away comments and types first. These are backstops for familiar
  // shortcuts. The stopped-worker and paired release tests check semantics.
  function reject(file: string, pattern: RegExp, message: string) {
    const source = files.get(file);
    if (source && pattern.test(sources.transformSync(source))) errors.push(file + " " + message);
  }
  reject(matching, /\b(?:active|busy|quality|policy|defaults|coverage|edition|eligibleAt|upgrade|transfer|owners|format|fetch|Bun|process|globalThis)\b/,
    "matching can see more than item references");
  reject(targets, /\b(?:lifecycle_(?!(?:items|demands|suspensions|tv_items)\b)\w+|jobs|operations|(?:movie|tv)_version_keys|active_version_id|policy_json|facts_json)\b/i,
    "demand lookup inspected lifecycle state");
  reject(route, /\b(?:lifecycle_publications|satisfactoryMovie|eligibleAt|minimumGain|considerUpgrade|grade|bestClaim|rankOffers|admit|createJob)\b/,
    "feed route bypassed the engine or reservation adapter");
  for (const file of [admission, reservation])
    reject(file, /\b(?:satisfactoryMovie|evaluateVideoQuality|minimumGain|grade|rankOffers|bestClaim)\b/,
      "admission is making a quality decision");
  reject(binding, /\b(?:bookFeedEvidence|movieFeedEvidence|tvFeedEvidence|workFeedEvidence|retainedFeedEvidence|matchBookFeed|matchMovieFeed|matchTvFeed|admit)\b/,
    "old feed workflow or direct admission");
  for (const file of ["src/worker/book-feeds.ts", "src/worker/work-feed.ts", "src/worker/feed-matching.ts",
    "src/worker/book-demand.ts", "src/worker/family-policy.ts", "src/tv/season-pack-reuse.ts",
    "src/media/cross-seed-feed.ts", "packages/books/feed.ts", "packages/movies/feed.ts"])
    if (files.has(file)) errors.push("Retired feed workflow " + file);
  return errors.sort();
}

// Exercise the same rules used on the checkout. Each independent change must
// introduce its own diagnostic, even on an otherwise green application.
export function checkDiscoveryControls() {
  const edges: Graph = new Map([[route, new Set([matching, targets, reservation, step, journal])]]);
  const files = new Map([matching, targets, route, reservation, binding, admission, journal, step, host].map(f => [f, ""]));
  assert.deepEqual(discoveryViolations(files, edges), []);
  for (const [from, to] of [[matching, "bun:sqlite"], [matching, "src/public-barrel.ts"],
    [targets, "src/runtime/persistence/engine-request.ts"], [binding, reservation],
    [admission, "packages/video/quality.ts"], [host, "packages/engine/offer.ts"],
    [host, "src/worker/provider-step.ts"]] as const) {
    const graph = new Map(edges).set(from, new Set([to]));
    assert.deepEqual(discoveryViolations(files, graph), [from + " -> " + to]);
  }
  for (const [file, bad] of [
    [targets, 'db.query("SELECT i.id FROM lifecycle_items i LEFT JOIN lifecycle_publications p ON p.item_id=i.id WHERE p.item_id IS NULL OR i.format=\'audio\'")'],
    [matching, "return x.active ? x.coverage : x.item"],
    [admission, "if (satisfactoryMovie(db, target)) return []"],
    [binding, "jobs.admit(command)"],
    [route, "if (bestClaim(state, claims, item)) enqueue()"],
  ] as const) {
    const broken = new Map(files).set(file, "export function example() { " + bad + " }");
    assert.equal(discoveryViolations(broken, edges).length, 1, "Missed discovery shortcut in " + file);
  }
}
