import { test, expect } from "bun:test";
import { copyFile } from "node:fs/promises";
import { join } from "node:path";
import { fixture } from "../fixtures/pressure";
import { scenario } from "../architecture/lifecycle-library";
import { calls, presentFeed, type Offering } from "../architecture/lifecycle-client";

const title = "A Work S01E01-E02 1080p";
const pair: Offering = { media: "tv", title, path: title + ".mkv", file: "video.mkv" };
const season = { tmdbId: 70, seasonNumbers: [1] };

test("a shared request survives an empty search and withdrawal, then resumes from RSS after restart", async () => {
  await using f = await fixture();
  const app = await scenario(f, "shared-retry");
  await app.present([{ ...pair, visible: false }]);
  const { request: first } = await app.rpc("tv.request", season);
  const { request: second } = await app.rpc("tv.request", season, 1);
  await app.run();
  expect(app.active()).toEqual([]);
  const searches = app.count("search");
  expect(searches).toBeGreaterThan(0);
  await app.rpc("tv.withdraw", { requestId: first.requestId });
  await app.present([{ ...pair, visible: false }]);
  await presentFeed(f.root, "tv", [pair]);
  await app.rpc("indexerFeeds.sync", {});
  await app.run();
  expect(app.count("search")).toBe(searches);
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toHaveLength(2);
  expect((await app.rpc("tv.myRequest", { requestId: second.requestId }, 1)).request.availableEpisodes).toBe(2);
  expect(app.notices()).toBe(1);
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
