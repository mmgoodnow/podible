import { test, expect } from "bun:test";
import { copyFile } from "node:fs/promises";
import { join } from "node:path";
import { fixture } from "../fixtures/pressure";
import { assertAssemblyReplay } from "../architecture/lifecycle-assembly-replay";
import { scenario } from "../architecture/lifecycle-library";
import { calls, completeTransfer, presentFeed, sourceRow, type Offering } from "../architecture/lifecycle-client";

const title = "A Work S01E01-E02 1080p";
const pair: Offering = { media: "tv", title, path: title + ".mkv", file: "video.mkv" };
const season = { tmdbId: 70, seasonNumbers: [1] };

for (const [name, missing, received] of [
  ["a shared request survives an empty search and withdrawal, then resumes from RSS after restart", false],
  ["after partial withdrawal a shared RSS release hands off only the missing episode", true],
  ["an RSS page received before withdrawal fulfills the remaining request after restart without another poll", false, true],
] as const) test(name, async () => {
  await using f = await fixture();
  const app = await scenario(f, "shared-retry");
  if (!missing) {
    const entry = app.tv.entry();
    entry.episodes = entry.episodes.filter(e => e.key !== "tvdb:7003");
    app.tv.setEntry(entry);
  }
  await app.present([{ ...pair, visible: false }]);
  const { request: first } = await app.rpc("tv.request", season);
  const { request: second } = await app.rpc("tv.request", season, 1);
  await app.run();
  expect(app.active()).toEqual([]);
  expect(app.count("search")).toBe(1);
  const withdraw = () => app.rpc("tv.withdraw", { requestId: first.requestId });
  if (!received) await withdraw();
  await presentFeed(f.root, "tv", [pair]);
  await app.rpc("indexerFeeds.sync", {});
  if (received) {
    await app.run("one-turn");
    expect(app.count("rss-page")).toBe(1);
    expect(app.count("accepted")).toBe(0);
    await withdraw();
  }
  await app.run();
  expect(app.count("rss-page")).toBe(1);
  const searches = calls(f.root).filter(c => c.kind === "search" || c.kind === "accepted").map(c => c.kind);
  expect(searches).toEqual(missing ? ["search","accepted","search"] : ["search","accepted"]);
  const scopes = app.sql(`SELECT facts->>'$.catalog.items' FROM lifecycle_engine_events
    WHERE acquisition_id IS NOT NULL AND turn=0 ORDER BY id`).map(([value]) =>
      (JSON.parse(String(value)) as {subject:string}[]).map(item=>item.subject));
  expect(scopes).toEqual(missing ? [["tvdb:7001","tvdb:7002","tvdb:7003"],["tvdb:7003"]] : [["tvdb:7001","tvdb:7002"]]);
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toHaveLength(2);
  expect((await app.rpc("tv.myRequest", { requestId: second.requestId }, 1)).request.availableEpisodes).toBe(2);
  const audience = app.sql("SELECT user_id FROM lifecycle_requests WHERE withdrawn_at IS NULL");
  expect(audience).toHaveLength(1);
  expect(audience[0]![0]).not.toBe(f.user.id);
  expect(app.sql(`SELECT value_json->>'$.userId' FROM app_state
    WHERE key LIKE 'notifications:delivery:v1:pending:%'`)).toEqual(audience);
  const replay = await assertAssemblyReplay(f.db);
  expect(replay.journals[0]).toMatchObject({ phase:"satisfied", delivered:1, adds:1 });
}, 30_000);

test("withdrawing the last viewer from a parked search prevents RSS downloads and notices", async () => {
  await using f = await fixture();
  const app = await scenario(f, "no-viewers");
  await app.present([{ ...pair, visible: false }]);
  const { request } = await app.rpc("tv.request", season);
  await app.run();
  await app.rpc("tv.withdraw", { requestId: request.requestId });
  await presentFeed(f.root, "tv", [pair]);
  await app.rpc("indexerFeeds.sync", {});
  await app.run();
  expect(app.count("search")).toBe(1);
  expect(app.count("accepted")).toBe(0);
  expect(app.active()).toEqual([]);
  expect(app.notices()).toBe(0);
}, 30_000);

test("a double episode interrupted after destination verification is published once across restart", async () => {
  await using f = await fixture();
  const app = await scenario(f, "shared-verification");
  await app.present([pair]);
  const { request } = await app.rpc("tv.request", season);
  await app.run("crash-before-activation");
  expect(app.active()).toEqual([]);
  expect(app.notices()).toBe(0);
  expect(app.count("accepted")).toBe(1);
  expect(app.count("plex")).toBeGreaterThan(0);
  await app.run();
  expect((await app.rpc("tv.myRequest", { requestId: request.requestId })).request.availableEpisodes).toBe(2);
  expect(app.count("accepted")).toBe(1);
  expect(app.notices()).toBe(1);
  expect(app.active()).toHaveLength(2);
  const files = app.sql("SELECT item_id,file_id FROM lifecycle_version_files");
  expect(files).toHaveLength(2);
  expect(files.map(row => row[0]).sort()).toEqual(app.active());
  expect(new Set(files.map(row => row[1])).size).toBe(1);
  expect(calls(f.root).filter(c => c.kind === "plex").every(c => c.subject.includes("S01E01"))).toBe(true);
}, 30_000);

test("a partially visible pack waits for the missing destination proof without another download", async () => {
  await using f = await fixture();
  const app = await scenario(f, "partial-destination");
  const members = ["S01E01", "S01E02"].map(code => ({ path: "A Work " + code + " 1080p.mkv", file: "video.mkv" }));
  await app.present([{ ...pair, path: title, file: "", members }]);
  // The independent destination initially sees different bytes for episode two.
  const second = join(f.root, "S01E02.mkv");
  await copyFile(join(f.root, "small.mkv"), second);
  const { request } = await app.rpc("tv.request", season);
  const available = async () => (await app.rpc("tv.myRequest", { requestId: request.requestId })).request.availableEpisodes;
  const proofs = () => calls(f.root).filter(c => c.kind === "plex").map(c => c.subject);
  await app.run();
  expect(proofs().some(path => path.includes("S01E02"))).toBe(true);
  expect(await available()).toBeLessThan(2);
  expect(app.count("accepted")).toBe(1);
  await copyFile(join(f.root, "video.mkv"), second);
  await app.run("next-search");
  expect(await available()).toBe(2);
  expect(app.count("accepted")).toBe(1);
  expect(app.notices()).toBe(1);
}, 30_000);

test("completion after partial withdrawal publishes for the remaining viewer without another add", async () => {
  await using f = await fixture();
  const app = await scenario(f, "shared-completion");
  const entry = app.tv.entry();
  entry.episodes = entry.episodes.filter(e => e.key !== "tvdb:7003");
  app.tv.setEntry(entry);
  await app.present([{...pair, incomplete:true}]);
  const {request:first} = await app.rpc("tv.request",season);
  const {request:second} = await app.rpc("tv.request",season,1);
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toEqual([]);
  expect(app.notices()).toBe(0);
  await app.rpc("tv.withdraw",{requestId:first.requestId});
  await completeTransfer(f.root,pair);
  const hash = sourceRow(f.root,pair).infoHash!;
  expect(f.repo.operations.signalTransfers("torrent:"+hash)).toBe(1);
  await app.run();
  expect(app.sql("SELECT count(*) FROM lifecycle_engine_events WHERE event->>'$.signal'='transfer'")).toEqual([[1]]);
  expect(app.count("accepted")).toBe(1);
  expect(app.count("search")).toBe(1);
  expect(app.active()).toHaveLength(2);
  expect((await app.rpc("tv.myRequest",{requestId:second.requestId},1)).request.availableEpisodes).toBe(2);
  const audience = app.sql("SELECT user_id FROM lifecycle_requests WHERE withdrawn_at IS NULL");
  expect(audience).toHaveLength(1);
  expect(audience[0]![0]).not.toBe(f.user.id);
  expect(app.sql(`SELECT value_json->>'$.userId' FROM app_state
    WHERE key LIKE 'notifications:delivery:v1:pending:%'`)).toEqual(audience);
  const replay = await assertAssemblyReplay(f.db);
  expect(replay.journals[0]).toMatchObject({phase:"satisfied",delivered:1,adds:1});
},30_000);
