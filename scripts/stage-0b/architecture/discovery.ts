import assert from "node:assert/strict";
import { createScanner, SyntaxKind } from "typescript/unstable/ast";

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
const gateway = "packages/lifecycle/engine-decision.ts";
const allocation = "src/db/lifecycle/admission.ts";
const scheduling = "src/runtime/persistence/acquisition-queue.ts";
const dispatcher = "src/worker/operation-dispatcher.ts";
const demand = "packages/engine/demand.ts";
const intake = "src/runtime/persistence/engine-intake.ts";
const view = "src/runtime/persistence/engine-view.ts";
const invoker = "src/worker/invoker.ts";
const lifecycle = "src/worker/bindings/lifecycle.ts";
const required = new Map([
  [route, [intake, matching, targets, reservation, journal, gateway]],
  [intake, [journal]], [binding, [intake]], ["src/http.ts", [intake]],
  [allocation,[gateway]], [dispatcher,[lifecycle,scheduling]], [scheduling,[reservation]], [step,[demand]],
  [gateway, [step, journal]], [view, [gateway]], [lifecycle, [gateway, host]],
]);
const boundaries = [matching, targets, intake, route, reservation, binding, admission, journal, step, host, gateway, view, lifecycle, allocation, dispatcher, scheduling];
const privateDecisions = /^packages\/engine\/(?:consider|offer|quality|plans|consolidation|receipts|apply)\.ts$/;
// Readers and catalog adapters translate names into evidence. A decision
// must survive substituting an opaque family and quality vocabulary.
const familyLiteral = /^["'`](?:book|movie|tv|audio|audiobook|ebook|mp3|m4b|epub|pdf|season|season-pack|episode|1080p|720p|tvdb:aired)["'`]$/i;
const ranking = /\/(?:quality|rankings|offer|consider|rules)\.ts$/;
const retiredBookWorkflow = /\b(?:assessBookUpgrade|assessBookQuality|bookQualityAssessmentSchema|reviewBookCandidate|stageBookUpgrade|finalizeBookUpgrade|currentBookQualityBaseline|planSnatchGroup|bookAutomaticUpgradeAllowed|chooseBookPublications|selectPreferredAudioManifestation)\b/;
// Keep retired orchestration off the production graph, including relocated entry points.
const retiredPreferences = /\b(?:evaluateVideoQuality|compareVideoQuality|assessVideoUpgrade|assessCompatibleUpgrade|movieEligibility|minimumGain)\b/;
const retiredWorkflow = /\b(?:stageInitialBook|stageBookRepair|finalizeBookPublication|queueTvAcquisition|queueTvSeasons|queueTvPackFallback|registerLibraryDownload|inspectPinnedDownload|submitDownloads|executeSeed)\b/;
const isolated = /^src\/(?:worker\/(?:provider-step|publication-wait|video-maintenance|media-completion)|library\/quality-state|tv\/acquisition-input|media\/(?:transfer-manager|seed-execution))\.ts$/;

// The existing graph includes type imports, re-exports and resolved relative
// paths. No helper, even an apparently innocuous barrel, can widen the
// matcher's input. The target lookup needs only identity and request tables.
export function discoveryViolations(files: Map<string, string>, edges: Graph) {
  const errors: string[] = [];
  const sources = new Bun.Transpiler({ loader: "ts", target: "bun" });
  const allowed = new Set(["bun:sqlite", "packages/database/index.ts", "packages/application/formats.ts"]);
  for (const file of boundaries) {
    if (!files.has(file)) errors.push("Missing discovery boundary " + file);
  }
  for (const [file, imports] of edges) for (const dep of imports) {
    if (file === matching || isolated.test(dep) || (file === targets && !allowed.has(dep)) ||
        (dep === reservation && ![route, scheduling].includes(file)) ||
        (dep === step && ![gateway, session].includes(file)) ||
        (privateDecisions.test(dep) && !file.startsWith("packages/engine/")) ||
        (([admission, reservation, binding, gateway, "src/worker/indexer-feeds.ts"].includes(file) ||
          file.startsWith("src/worker/lifecycle/")) && ranking.test(dep)))
      errors.push(file + " -> " + dep);
  }
  for (const [file, deps] of required) for (const dep of deps)
    if (!edges.get(file)?.has(dep)) errors.push(file + " disconnected from " + dep);

  // Include overloads, renamed imports and re-exports. Transpilation alone
  // drops declarations and would miss a second public decision signature.
  for (const [file, source] of files) {
    if (file !== journal && /\b(?:update|insert(?:\s+or\s+\w+)?\s+into|delete\s+from|replace\s+into)\s+["`\[]?lifecycle_engine_(?:events|deliveries|terms|readings)\b/i.test(source))
      errors.push(file + " writes the engine journal");
    if (source.includes("lifecycle_engine_feed_decisions")) errors.push(file + " uses the separate feed journal");
    if (isolated.test(file)) errors.push("Retired workflow " + file);
    if (file === "packages/engine/consolidation.ts" || file === "packages/policy/quality.ts")
      errors.push("Retired comparison module " + file);
    if (!file.endsWith(".sql") && retiredPreferences.test(source))
      reject(file, retiredPreferences, "uses a retired quality evaluator or relative threshold");
    if (retiredWorkflow.test(source) && !file.endsWith(".sql"))
      reject(file, retiredWorkflow, "uses a retired workflow");
    if (file === "src/library/quality-agent.ts") errors.push("Retired book reviewer " + file);
    if (retiredBookWorkflow.test(source) && !file.endsWith(".sql"))
      reject(file, retiredBookWorkflow, "uses the retired book upgrade workflow");
    if (!file.startsWith("packages/engine/") && !edges.get(file)?.has(demand) && !edges.get(file)?.has(step) && !edges.get(file)?.has(journal)) continue;
    const scan = createScanner(true, undefined, source);
    let declarations = 0, previous = "";
    while (scan.scan() !== SyntaxKind.EndOfFile) {
      const token = scan.getTokenText();
      if ((file === "packages/engine/values/preference.ts" || (file.startsWith("packages/engine/") && !file.startsWith("packages/engine/values/"))) &&
          familyLiteral.test(token)) {
        errors.push(file + " uses a media-specific value in a shared decision");
        break;
      }
      if (file !== step && file !== demand && edges.get(file)?.has(demand) &&
          ["planAdmission", "admissionEligibility", "admissionGroups", "dispatchAdmission", "reserveItems"].includes(token)) {
        errors.push(file + " bypasses reservation planning in step");
        break;
      }
      if (file === step && previous === "function" && token === "step") declarations++;
      if (file !== gateway && ((edges.get(file)?.has(step) && token === "step") ||
          (edges.get(file)?.has(journal) && token === "commitEvent") ||
          ((previous === "import" || previous === "export") && token === "*"))) {
        errors.push(file + " bypasses the decision gateway");
        break;
      }
      if (token === "FeedDecision" || token === "FeedState" || token === "FeedInput") {
        errors.push(file + " restores a separate feed contract");
        break;
      }
      previous = token;
    }
    if (file === step && declarations !== 1) errors.push("Expected one step signature");
  }

  // Compile away comments and types first. These are backstops for familiar
  // shortcuts. The stopped-worker and paired release tests check semantics.
  function reject(file: string, pattern: RegExp, message: string) {
    const source = files.get(file);
    if (source && pattern.test(sources.transformSync(source))) errors.push(file + " " + message);
  }
  reject(allocation, /\b(?:ensureJob|linkJob|enqueueExecution|createJob|jobId|job_executions|dispatchAdmission|planAdmission)\b/,
    "admission assigned work to a job or planned outside step");
  reject(scheduling, /\b(?:jobs|JobStore|jobId|job_executions|job_id)\b/, "acquisition scheduling depends on a job");
  reject(invoker, /\b(?:dispatchLifecycle|driveLifecycle|projectContinuation)\b/, "acquisition dispatched as a job");
  for (const file of [host, lifecycle, journal, session, "src/runtime/persistence/engine-request.ts"])
    reject(file, /\b(?:job_id|jobId|job_executions|execution_generation|JobRow|BaseTurn)\b/,
      "acquisition execution depends on a job");
  reject(matching, /\b(?:active|busy|quality|policy|defaults|coverage|edition|eligibleAt|upgrade|transfer|owners|format|fetch|Bun|process|globalThis)\b/,
    "matching can see more than titles and references");
  reject(targets, /\b(?:lifecycle_(?!(?:works|items|demands|suspensions|tv_items)\b)\w+|jobs|operations|(?:movie|tv)_version_keys|active_version_id|policy_json|facts_json)\b/i,
    "demand lookup inspected lifecycle state");
  reject(route, /\b(?:lifecycle_publications|satisfactoryMovie|eligibleAt|minimumGain|considerUpgrade|grade|bestClaim|rankOffers|admit|createJob)\b/,
    "feed route bypassed the engine or reservation adapter");
  reject(intake, /\b(?:decide|lifecycle_(?:publications|acquisitions|demands)|satisfactoryMovie|eligibleAt|minimumGain|considerUpgrade|grade|bestClaim|rankOffers|admit|assignFeed)\b/,
    "intake evaluated demand or authorized work");
  for (const file of [admission, reservation])
    reject(file, /\b(?:satisfactoryMovie|evaluateVideoQuality|minimumGain|grade|rankOffers|bestClaim)\b/,
      "admission is making a quality decision");
  for (const file of ["engine-book-output", "engine-video-output", "engine-ordered-output", "engine-library", "engine-request"])
    reject("src/runtime/persistence/" + file + ".ts", /\b(?:rankOffers|bestClaim|grade|minimumGain|assessCompatibleUpgrade|acceptCandidate)\b/,
      "persistence is deciding whether to upgrade");
  reject(binding, /\b(?:bookFeedEvidence|movieFeedEvidence|tvFeedEvidence|workFeedEvidence|retainedFeedEvidence|matchBookFeed|matchMovieFeed|matchTvFeed|admit)\b/,
    "old feed workflow or direct admission");
  for (const file of ["packages/engine/consider.ts", "src/runtime/persistence/engine-remainder.ts",
    "src/worker/book-feeds.ts", "src/worker/work-feed.ts", "src/worker/feed-matching.ts",
    "src/worker/book-demand.ts", "src/worker/family-policy.ts", "src/tv/season-pack-reuse.ts",
    "src/media/cross-seed-feed.ts", "packages/books/feed.ts", "packages/movies/feed.ts"])
    if (files.has(file)) errors.push("Retired feed workflow " + file);
  return errors.sort();
}

// Exercise the same rules used on the checkout. Each independent change must
// introduce its own diagnostic, even on an otherwise green application.
export function checkDiscoveryControls() {
  const edges: Graph = new Map([...required].map(([file, deps]) => [file, new Set(deps)]));
  const files = new Map(boundaries.map(f => [f, ""]));
  edges.set(session,new Set([step]));
  edges.set(host,new Set([journal]));
  edges.set(admission, new Set([demand]));
  files.set(step, "export function step() {}");
  assert.deepEqual(discoveryViolations(files, edges), []);
  for (const [from, to] of [[matching, "bun:sqlite"], [matching, "src/public-barrel.ts"],
    [targets, "src/runtime/persistence/engine-request.ts"], [binding, reservation],
    [admission, "packages/video/quality.ts"], [host, "packages/engine/offer.ts"],
    [host, "packages/engine/plans.ts"], [route, "packages/engine/consolidation.ts"], [route, "packages/engine/quality.ts"],
    [route, step], [host, step], [host, "packages/video/quality.ts"], [host, "src/worker/provider-step.ts"]] as const) {
    const graph = new Map(edges).set(from, new Set([...(edges.get(from) ?? []), to]));
    assert.deepEqual(discoveryViolations(files, graph), [from + " -> " + to]);
  }
  for (const [file, source] of [
    ["packages/engine/values/preference.ts", 'if (item.format === "tv") rate(offer)'],
    ["packages/engine/plans.ts", "if (gain >= profile.minimumGain) promote()"],
    ["packages/video/quality.ts", "export function evaluateVideoQuality() {}"],
    ["packages/engine/consolidation.ts", ""],
    ["packages/policy/quality.ts", ""],
    ["packages/engine/offer.ts", 'if (item.format === "tv") consolidate(offer)'],
    ["packages/engine/group.ts", "export const upgrade = format === 'm4b'"],
    [step, "export function step(i: string): void; export function step(i: unknown) {}"],
    [step, "export function step() {} type FeedDecision = unknown"],
    [session, 'import { step as evaluate } from "@podible/engine/step"'],
    [route, 'import { commitEvent as save } from "@podible/lifecycle/engine-journal"'],
    [admission, 'import {reserveItems as choose} from "@podible/engine/demand"'],
    [allocation, 'function project() { ensureJob() }'],
    [host, 'export const owner = input.jobId'],
    [invoker, 'dispatchLifecycle(db, job)'],
    ["src/library/quality-agent.ts", "export function review() {}"],
    ["src/library/quality-state.ts", ""],
    ["src/tv/acquisition-input.ts", ""],
    ["src/media/transfer-manager.ts", ""],
    ["src/media/seed-execution.ts", ""],
    ["src/library/relocated.ts", "export function finalizeBookUpgrade() {}"],
    ["src/library/relocated.ts", "export function finalizeBookPublication() {}"],
    ["src/tv/relocated.ts", "export function queueTvSeasons() {}"],
    ["src/media/relocated.ts", "export function registerLibraryDownload() {}"],
    ["src/media/relocated.ts", "export function executeSeed() {}"],
    ["src/db/lifecycle/book-versions.ts", "export const winner = chooseBookPublications(db, id)"],
    ["src/runtime/persistence/engine-book-output.ts", "if (acceptCandidate(copy)) publish(copy)"],
    [host, 'db.run("UPDATE lifecycle_engine_events SET decision = ?")'],
  ] as const) {
    assert.equal(discoveryViolations(new Map(files).set(file, source), edges).length, 1, source);
  }
  for (const [file, bad] of [
    [targets, 'db.query("SELECT i.id FROM lifecycle_items i LEFT JOIN lifecycle_publications p ON p.item_id=i.id WHERE p.item_id IS NULL OR i.format=\'audio\'")'],
    [matching, "return x.active ? x.coverage : x.item"],
    [admission, "if (satisfactoryMovie(db, target)) return []"],
    [binding, "jobs.admit(command)"],
    [intake, "db.query('SELECT * FROM lifecycle_demands')"],
    [route, "if (bestClaim(state, claims, item)) enqueue()"],
  ] as const) {
    const broken = new Map(files).set(file, "export function example() { " + bad + " }");
    assert.equal(discoveryViolations(broken, edges).length, 1, "Missed discovery shortcut in " + file);
  }
}
