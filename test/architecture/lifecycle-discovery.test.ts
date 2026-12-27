import { expect, setSystemTime, spyOn, test } from "bun:test";
import { copyFile, mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { createPodibleFetchHandler } from "../../src/http";
import { readAutobrrConfig } from "../../src/media/autobrr";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { assertAssemblyReplay } from "./lifecycle-assembly-replay";
import { calls, completeTransfer, prepare, presentFeed, record, sourceRow, type Offering } from "./lifecycle-client";

// The catalog dates use a real epoch. Report times relative to this origin
// so that both the push and RSS runs receive their first offer at t=1000.
const origin = Date.parse("2027-01-01T00:00:00Z");
const at = (offset: number) => setSystemTime(origin + offset);
const hook = readAutobrrConfig({
  AUTOBRR_URL: "https://autobrr.invalid", AUTOBRR_API_KEY: "fixture-key",
  AUTOBRR_PODIBLE_URL: "https://podible.invalid", AUTOBRR_DOWNLOAD_ORIGINS: "https://tracker.invalid",
})!;
const episode = (label: string): Offering => ({
  title: label, media: "tv", path: label + ".mkv", file: "video.mkv", visible: false,
});
const clear = episode("A Work S01E01 1080p");
const ambiguous = episode("A Work 1080p");
const sibling = episode("A Work S01E02 1080p");
const late = { ...episode("A Work S01E01 WEB 1080p"), visible: true };

function start(root: string, mode = "finish") {
  const child = Bun.spawn([process.execPath, join(import.meta.dir, "lifecycle-worker.ts"), root, mode], {
    env: { ...process.env, DISCOVERY_CLOCK_MS: String(Date.now()) }, stdout: "pipe", stderr: "pipe", timeout: 25_000,
  });
  const result = Promise.all([child.exited, new Response(child.stderr).text(), new Response(child.stdout).text()]);
  return async () => {
    const [code, stderr, stdout] = await result;
    if (mode === "crash" ? child.signalCode !== "SIGKILL" : code !== 0)
      throw Error(mode + " worker exited " + code + " " + stderr + " " + stdout);
    return child.pid;
  };
}

async function setup(f: Awaited<ReturnType<typeof fixture>>, { includeFuture = false, holdSearch = false, adjacent = false } = {}) {
  const { root, repo, settings, db } = f;
  const tv = fixtureTvCatalog(), entry = tv.entry();
  entry.episodes = entry.episodes.filter(ep => ep.key === "tvdb:7001" || ((includeFuture || adjacent) && ep.key === "tvdb:7002"));
  entry.episodes[0]!.airDate = "2020-01-01";
  if (includeFuture) entry.episodes[1]!.airDate = "2099-01-01";
  if (adjacent) entry.episodes[1]!.airDate = "2020-01-02";
  tv.setEntry(entry);
  Object.assign(settings.tv, { managedRoot: join(root, "tv"), plexSectionId: "9", plexViewPath: "/fixture/tv" });
  settings.torznab = [{ name: "Fixture", baseUrl: "https://tracker.invalid/Fixture/api" }];
  settings.notifications.delivery = "live";
  Object.assign(settings.notifications.email, {
    host: "smtp.invalid", from: "podible@example.test", recipients: f.user.id + "=viewer@example.test",
  });
  repo.settings.updateSettings(settings);
  await mkdir(settings.tv.managedRoot, { recursive: true });
  await prepare(root);
  // The feed entries are available only by locator, even after restart.
  // Only the deliberately blocked search can return a competing title.
  const first = adjacent ? { ...clear, visible: true, incomplete: true } : clear;
  const offers = [ambiguous, first, sibling, ...(holdSearch ? [late] : [])];
  await writeFile(join(root, "offerings.json"), JSON.stringify(offers));
  const token = rpcToken(repo, f.user.id);
  const serve = createPodibleFetchHandler(db, Date.now(), null, { autobrr: hook, rpcProviders: { tv } });
  async function rpc(method: string, params: object = {}) {
    const res = await serve(new Request("https://podible.invalid/rpc", { method: "POST",
      headers: { authorization: "Bearer " + token, "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    }));
    const body = await res.json() as { result: any; error?: unknown };
    if (body.error || !res.ok) throw Error(method + " " + JSON.stringify(body.error));
    return body.result;
  }
  async function push(offering: Offering) {
    const row = sourceRow(root, offering);
    record(root, "push", row.title);
    const res = await serve(new Request(hook.callbackUrl, { method: "POST",
      headers: { authorization: hook.authorization, "content-type": "application/json" },
      body: JSON.stringify({ event: "release.new", data: { indexer: { name: row.provider },
        release: { protocol: "torrent", type: "tv", name: row.title, size: row.sizeBytes, download_url: row.url },
      } }),
    }));
    expect(res.status).toBe(204);
  }
  const { request: { requestId } } = await rpc("tv.request", { tmdbId: 70, seasonNumbers: [1] });
  const view = async () => (await rpc("tv.myRequest", { requestId })).request;
  const count = (kind: string) => calls(root).filter(call => call.kind === kind).length;
  const sql = (query: string) => db.query(query).values();
  const inbox = () => db.query(`SELECT i.id,i.feed_id AS endpoint,i.first_seen_at AS seen,
    i.payload_json->>'$.title' AS title,i.payload_json->>'$.provider' AS provider
    FROM release_inbox i ORDER BY i.id`).all() as {id:number;endpoint:string;seen:string;title:string;provider:string}[];
  const notices = () => sql("SELECT key FROM app_state WHERE key LIKE 'notifications:delivery:v1:pending:%'");
  const actions = () => sql(`SELECT acquisition_id,event_id,turn,at,event->>'$.kind',
    decision->>'$.effects[0].action.kind' FROM lifecycle_engine_events ORDER BY acquisition_id,turn`);
  const origins = () => sql(`SELECT l.value->>'$.title',l.value->>'$.id',p.value->>'$.transport',
    p.value->>'$.entry',p.value->>'$.endpoint',p.value->>'$.firstSeenAt'
    FROM lifecycle_engine_events e JOIN json_each(e.facts,'$.listings') l
    JOIN json_each(l.value,'$.foundBy') p WHERE e.acquisition_id IS NOT NULL AND p.value->>'$.via'='feed'`);
  const operations = () => sql(`SELECT j.id,j.type,o.status,o.due_ms FROM jobs j JOIN job_executions e ON e.job_id=j.id
    JOIN operations o ON o.id=e.run_id
    UNION ALL
    SELECT a.id,o.kind,o.status,o.due_ms FROM lifecycle_acquisitions a JOIN operations o ON o.id='acquisition:' || a.id
    ORDER BY 1`);
  if (!holdSearch) await start(root)();
  expect(count("search")).toBe(holdSearch ? 0 : 1);
  expect(count("add-request")).toBe(adjacent ? 1 : 0);
  const waiting = operations().filter(r => r[1] === "acquisition");
  expect(waiting).toHaveLength(1);
  if (!holdSearch) {
    expect(waiting[0]![2]).toBe("waiting");
    expect(Number(waiting[0]![3])).toBeGreaterThan(origin + 1000);
  }
  expect((await view()).availableEpisodes).toBe(0);
  return { rpc, push, view, sql, inbox, notices, actions, origins, operations, count, waiting: waiting[0]! };
}

async function save(f: Awaited<ReturnType<typeof fixture>>, name: string, observations: object) {
  const replay = await assertAssemblyReplay(f.db);
  if (!process.env.STAGE1_CAPTURE) return;
  const target = join(process.env.STAGE1_CAPTURE, name);
  await mkdir(target, { recursive: true });
  await writeFile(join(target, "observations.json"), JSON.stringify({ ...observations, replay }, null, 2));
  await copyFile(join(f.root, "external.jsonl"), join(target, "external.jsonl"));
  const turns = f.db.query(`SELECT id,event_id,acquisition_id,turn,at,event,state,facts,decision
    FROM lifecycle_engine_events ORDER BY id`).all();
  await writeFile(join(target, "journal.json"), JSON.stringify(turns, null, 2));
}

for (const intake of ["push", "rss"] as const) test("S02." + intake + " reaches the client at the first receipt while another indexer is blocked", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  at(0);
  try {
    await using f = await fixture();
    const { root } = f;
    const app = await setup(f);
    const hash = sourceRow(root, clear).infoHash!;
    at(1000);
    await presentFeed(root, "tv", intake === "rss" ? [ambiguous, clear] : [], "Fixture", true);
    const sync = await app.rpc("indexerFeeds.sync");
    const finishPoll = start(root, "feed-gate");
    let beforeRestart: ReturnType<typeof calls>;
    try {
      const deadline = performance.now() + 8_000;
      while ((!app.count("indexer-blocked") || (intake === "rss" && app.inbox().length < 2)) &&
        performance.now() < deadline) await Bun.sleep(10);
      expect(app.count("indexer-blocked")).toBe(1);
      if (intake === "push") {
        await app.push(ambiguous);
        await app.push(clear);
      }
      expect(app.inbox().map(r => r.title)).toEqual([ambiguous.title, clear.title]);
      expect(app.inbox().every(r => Date.parse(r.seen) === origin + 1000)).toBe(true);
      // The other process holds an actual pending indexer page. No route or
      // engine call is stubbed. Kill only after the fake client records success.
      const pid = await start(root, "crash")();
      beforeRestart = calls(root);
      expect(beforeRestart.filter(c => c.kind === "accepted").map(c => [c.pid, c.subject])).toEqual([[pid, hash]]);
      expect(app.operations().find(r => r[0] === sync.jobId)?.[2]).toBe("running");
      expect(app.count("indexer-released")).toBe(0);
      expect(app.count("rss-page")).toBe(1);
      expect(app.count("search")).toBe(1);
      expect(app.count("model")).toBe(0);
      expect(app.notices()).toHaveLength(0);
      expect(app.sql("SELECT item_id FROM lifecycle_publications WHERE status='active'")).toEqual([]);
    } catch (error) {
      console.error(intake, { operations: app.operations(), actions: app.actions(), calls: calls(root), inbox: app.inbox() });
      throw error;
    } finally {
      await writeFile(join(root, "release-indexer"), "continue");
      await finishPoll();
    }
    const accepted = beforeRestart.find(c => c.kind === "accepted")!;
    const first = beforeRestart.find(c => intake === "push" ? c.kind === "push" && c.subject === clear.title : c.kind === "rss-page")!;
    const sequence = beforeRestart.filter(c => ["file-list","add-request","accepted"].includes(c.kind));
    expect(sequence.map(c => c.kind)).toEqual(["file-list", "add-request", "accepted"]);
    expect(sequence.every(c => c.clockMs === origin + 1000)).toBe(true);
    expect(beforeRestart.findIndex(c => c.kind === "indexer-blocked"))
      .toBeLessThan(beforeRestart.findIndex(c => c.kind === "rss-page"));
    expect(accepted.realMs).toBeGreaterThanOrEqual(first.realMs);
    const original = app.inbox().find(r => r.title === clear.title)!;
    expect(app.origins().filter(row => row[0] === clear.title)).toEqual([
      [clear.title, sequence[0]!.subject, intake, String(original.id), original.endpoint, original.seen],
    ]);
    const ambiguousOrigins = app.origins().filter(row => row[0] === ambiguous.title);
    if (intake === "rss") {
      expect(ambiguousOrigins).toHaveLength(1);
      const unresolved = app.sql(`SELECT l.value->>'$.listing',json_array_length(l.value,'$.prospects'),
        l.value->>'$.unresolved[0].reason' FROM lifecycle_engine_events e
        JOIN json_each(coalesce(e.event->'$.reading.results',e.event->'$.receipt.result.value.results')) l
        WHERE e.acquisition_id IS NOT NULL AND l.value->>'$.unresolved[0].reason' IS NOT NULL`);
      expect(unresolved).toEqual([[ambiguousOrigins[0]![1], 0, "missing-evidence"]]);
    } else expect(ambiguousOrigins).toEqual([]);
    expect(app.sql("SELECT facts->>'$.policy.assistance.mode' FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL AND turn=0")).toEqual([["off"]]);
    const deliveries = app.sql("SELECT acquisition_id,release_id,source_job_id FROM lifecycle_engine_deliveries");
    expect(deliveries.some(d => d[0] === app.waiting[0] && d[1] === original.id)).toBe(true);
    expect(app.actions().some(r => r[0] === app.waiting[0] && r[4] === "batch")).toBe(true);
    // Advance past the lost worker's lease, well before the scheduled retry.
    at(5_000);
    await start(root)();
    expect((await app.view()).availableEpisodes).toBe(1);
    expect(app.count("inspect-client")).toBeGreaterThan(0);
    expect(app.actions().some(r => r[5] === "reconcile")).toBe(true);
    expect(app.notices()).toHaveLength(1);
    const active = () => app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
    const published = active();
    expect(published).toHaveLength(1);
    at(10_000);
    await presentFeed(root, "tv", [clear], "Mirror");
    await app.rpc("indexerFeeds.sync");
    await start(root)();
    const seen = app.inbox().filter(r => r.title === clear.title);
    expect(seen.map(r => r.provider)).toEqual(["Fixture","Mirror"]);
    expect(seen[0]).toEqual(original);
    expect(seen[1]!.endpoint).not.toBe(original.endpoint);
    expect(Date.parse(seen[1]!.seen)).toBe(origin + 10_000);
    expect(app.count("search")).toBe(1);
    expect(app.count("file-list")).toBe(1);
    expect(app.count("add-request")).toBe(1);
    expect(app.count("accepted")).toBe(1);
    expect(app.count("model")).toBe(0);
    expect(app.operations().every(row => row[2] === "done")).toBe(true);
    expect(app.operations().filter(row => row[1] === "tv_feed_match")).toHaveLength(intake === "push" ? 3 : 2);
    expect(app.notices()).toHaveLength(1);
    expect(active()).toEqual(published);
    expect((await app.view()).availableEpisodes).toBe(1);
    const registrations = app.sql("SELECT native_id,registration_id FROM lifecycle_transfers");
    expect(registrations).toHaveLength(1);
    expect(registrations[0]![0]).toBe(hash);
    expect(offline).not.toHaveBeenCalled();
    const times = { firstReceiptMs: Date.parse(original.seen) - origin, clientAcceptedMs: accepted.clockMs - origin,
      clockAdvanceMs: accepted.clockMs - Date.parse(original.seen), realIngressToAcceptanceMs: accepted.realMs - first.realMs };
    expect(times.clockAdvanceMs).toBe(0);
    console.log("S02." + intake, times);
    await save(f, "S02." + intake, { origin, times, waiting: app.waiting, beforeRestart, registrations, published,
      deliveries, origins: app.origins(), inbox: app.inbox(), actions: app.actions(), operations: app.operations(),
      notices: app.notices(), modelCalls: app.count("model") });
  } finally { setSystemTime(); }
}, 40_000);

test("an unaired sibling cannot consume the waiting episode's RSS opportunity", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  at(0);
  try {
    await using f = await fixture();
    const app = await setup(f, { includeFuture: true });
    at(1000);
    await presentFeed(f.root, "tv", [sibling]);
    await app.rpc("indexerFeeds.sync");
    await start(f.root)();
    expect(app.inbox().map(r => r.title)).toEqual([sibling.title]);
    expect(app.operations().filter(row => row[1] === "tv_feed_match").map(row => row[2])).toEqual(["done"]);
    expect(app.sql("SELECT * FROM lifecycle_engine_deliveries")).toEqual([]);
    expect(app.count("file-list")).toBe(0);
    expect(app.count("add-request")).toBe(0);
    expect(app.sql("SELECT * FROM lifecycle_transfers")).toEqual([]);
    expect(app.notices()).toHaveLength(0);
    expect(offline).not.toHaveBeenCalled();
    expect((await app.view()).availableEpisodes).toBe(0);
    await save(f, "S02.unaired", { inbox: app.inbox(), operations: app.operations(), actions: app.actions(), notices: app.notices() });
  } finally { setSystemTime(); }
}, 25_000);

test("a push wakes the same acquisition while the worker's title search is still pending", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  at(0);
  try {
    await using f = await fixture();
    const { root } = f;
    const app = await setup(f, { holdSearch: true });
    at(1000);
    const finish = start(root, "search-gate");
    const wait = async (kind: string) => {
      const deadline = performance.now() + 8_000;
      while (!app.count(kind) && performance.now() < deadline) await Bun.sleep(10);
      expect(app.count(kind)).toBe(1);
    };
    try {
      await wait("search-blocked");
      expect(app.operations().find(row => row[0] === app.waiting[0])?.[2]).toBe("running");
      await app.push(clear);
      await writeFile(join(root, "match-push"), "ready");
      await wait("accepted");
      expect(app.count("search-released")).toBe(0);
    } catch (error) {
      console.error({ calls: calls(root), operations: app.operations(), actions: app.actions() });
      throw error;
    } finally {
      await writeFile(join(root, "match-push"), "ready");
      await writeFile(join(root, "release-search"), "continue");
      await finish();
    }
    const events = calls(root);
    const order = ["search-blocked", "match-tick", "file-list", "add-request", "accepted", "search-released"];
    const flow = events.filter(c => order.includes(c.kind));
    expect(flow.map(c => c.kind)).toEqual(order);
    expect(new Set(flow.map(c => c.pid)).size).toBe(1);
    expect(flow.at(-1)!.subject).toBe(late.title);
    expect(flow.find(c => c.kind === "accepted")?.subject).toBe(sourceRow(root, clear).infoHash!);
    expect(app.count("search")).toBe(1);
    expect(app.count("model")).toBe(0);
    expect(app.sql("SELECT DISTINCT acquisition_id FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL")).toEqual([[app.waiting[0]!]]);
    expect(app.sql("SELECT acquisition_id FROM lifecycle_engine_deliveries")).toEqual([[app.waiting[0]!]]);
    expect(app.operations().every(row => row[2] === "done")).toBe(true);
    expect(app.notices()).toHaveLength(1);
    expect((await app.view()).availableEpisodes).toBe(1);
    expect(offline).not.toHaveBeenCalled();
    await save(f, "S02.search", { flow, operations: app.operations(), origins: app.origins(), actions: app.actions(), notices: app.notices() });
  } finally { setSystemTime(); }
}, 35_000);

for (const via of ["push", "rss"] as const) test("a new episode starts via " + via + " while its sibling is still downloading, before the transfer poll", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  at(0);
  try {
    await using f = await fixture();
    const { root } = f;
    const app = await setup(f, { adjacent: true });
    const hashes = [clear, sibling].map(c => sourceRow(root, c).infoHash!);
    const observed = (kind: string) => calls(root).filter(c => c.kind === kind).map(c => c.subject);
    expect(observed("accepted")).toEqual([hashes[0]!]);
    expect(observed("receiving")).toContain(hashes[0]!);
    const due = Number(app.waiting[3]);
    at(1000);
    if (via === "push") {
      await app.push(clear); // the duplicate is deliberately first in line
      await app.push(sibling);
    } else {
      await presentFeed(root, "tv", [clear, sibling]);
      await app.rpc("indexerFeeds.sync");
    }
    await start(root)();
    const pending = app.operations();
    try {
      expect(observed("accepted")).toEqual(hashes);
      expect(calls(root).filter(c => c.kind === "accepted")[1]!.clockMs).toBe(origin + 1000);
      expect(app.count("completed-client")).toBe(0);
      expect(pending.filter(r => r[1] === "acquisition")).toEqual([app.waiting]);
      expect(app.actions().some(r => r[5] === "observe-transfer")).toBe(false);
      expect(app.count("search")).toBe(1);
      expect(app.notices()).toHaveLength(0);
      expect((await app.view()).availableEpisodes).toBe(0);
    } catch (error) {
      console.error({ pending, calls: calls(root).map(c => c.kind), actions: app.actions(), origins: app.origins(),
        links: app.sql("SELECT * FROM lifecycle_engine_deliveries") });
      throw error;
    }
    await completeTransfer(root, clear);
    at(due - origin);
    await start(root)();
    expect((await app.view()).availableEpisodes).toBe(2);
    expect(observed("add-request")).toEqual(hashes);
    expect(app.count("model")).toBe(0);
    expect(app.count("search")).toBe(1);
    expect(app.operations().every(row => row[2] === "done")).toBe(true);
    const versions = app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
    expect(versions).toHaveLength(2);
    expect(offline).not.toHaveBeenCalled();
    await save(f, "S02.adjacent-" + via, { pending, due, accepted: observed("accepted"), versions, operations: app.operations(),
      actions: app.actions(), origins: app.origins(), notices: app.notices() });
  } finally { setSystemTime(); }
}, 35_000);
