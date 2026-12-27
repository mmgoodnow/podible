import { expect, spyOn, test } from "bun:test";
import { readFile, realpath, stat, writeFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { fixture } from "../fixtures/pressure";
import { bindSchedule } from "../../src/worker";
import { scheduleTick } from "../../src/application/periodic";
import { JOB_TYPES, type JobName } from "../../src/job-types";
import { calls, presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";
import { worker } from "./lifecycle-probes";

const episodes = ["S01E01", "S01E02", "S01E03"];
const singles: Offering[] = episodes.map(code => ({
  title: "A Work " + code + " 1080p", media: "tv", file: code + ".mkv", path: "A Work " + code + " 1080p.mkv",
}));
function pack(title: string, order = [2, 0, 1]): Offering {
  return { title, media: "tv", file: "", path: title, visible: false,
    members: order.map(i => title.includes("720p")
      ? {path: singles[i]!.path.replace("1080p","720p"), file: "small.mkv"}
      : {path: singles[i]!.path, file: singles[i]!.file}) };
}

type Copy = { item: string; version: string; owner: string; transfer: string; hash: string; path: string };
async function season(f: Awaited<ReturnType<typeof fixture>>, name: string) {
  const { db, root, settings, repo } = f;
  const app = await scenario(f, name);
  // The episode bytes are different, and each one must end up at its own
  // exact Plex path even when the torrent lists its members out of order.
  for (const episode of singles) {
    const remux = Bun.spawnSync(["ffmpeg", "-v", "error", "-nostdin", "-i", join(root, "video.mkv"),
      "-c", "copy", "-metadata", "title=" + episode.title, join(root, episode.file)]);
    if (remux.exitCode !== 0) throw Error(remux.stderr.toString());
  }
  await app.present([singles[1]!, singles[2]!, singles[0]!]);
  const { request } = await app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [1] });
  const items = repo.tv.requestedEpisodeIds(request.requestId).map(id => "tv:" + request.targetId + ":" + id);
  expect(items).toHaveLength(3);
  const active = () => db.query<Copy, []>(`
    SELECT p.item_id AS item, p.version_id AS version, p.publisher_id AS owner, o.transfer_id AS transfer,
      t.native_id AS hash, f.path AS path
    FROM lifecycle_publications p
    JOIN lifecycle_file_sources s USING(item_id,version_id)
    JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
    JOIN lifecycle_transfers t ON t.id=o.transfer_id JOIN lifecycle_files f ON f.id=s.file_id
    WHERE p.status='active' ORDER BY p.item_id`).all();
  const { managedRoot, plexViewPath } = settings.tv;
  const object = (copy: Copy) => join(managedRoot, "objects", copy.path);
  const plex = () => calls(root).filter(c => c.kind === "plex").map(c => c.subject);
  const assertPlayback = async (copies: Copy[]) => {
    const view = await app.rpc("tv.myRequest", { requestId: request.requestId });
    expect(view.request.availableEpisodes).toBe(items.length);
    expect(active()).toEqual(copies);
    expect(copies.map(row => row.item)).toEqual(items);
    for (const [index, copy] of copies.entries()) {
      const verified = plex().filter(path => path.includes(" - " + episodes[index] + " - "));
      const paths = await Promise.all(verified.map(async path => {
        const local = join(managedRoot, "views/plex/tv", relative(plexViewPath, path));
        return realpath(local).catch(() => null);
      }));
      expect(paths).toContain(object(copy));
      expect((await readFile(object(copy))).equals(await readFile(join(root, singles[index]!.file)))).toBe(true);
    }
    expect(app.notices()).toBe(1);
  };
  await app.run();
  const before = active();
  expect(before.map(row => row.hash)).toEqual(singles.map(row => sourceRow(root, row).infoHash!));
  expect(new Set(before.map(row => row.transfer)).size).toBe(3);
  expect(app.count("accepted")).toBe(3);
  await assertPlayback(before);
  const metadata = app.count("file-list");
  const offers = [...singles];
  const poll = async (row: Offering, provider: string, mode = "finish") => {
    const searches = app.count("search");
    offers.push(row);
    await app.present(offers.map(o => ({ ...o, visible: false })));
    await presentFeed(root, "tv", [row], provider);
    const pages = app.count("rss-page");
    await app.rpc("indexerFeeds.sync", {});
    await app.run(mode);
    expect(app.count("rss-page")).toBe(pages + 1);
    expect(app.count("search")).toBe(searches);
  };
  return { app, active, before, object, metadata, plex, poll, assertPlayback, request };
}

test("RSS consolidates three 1080p episode transfers into one verified season pack without churn", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, active, before, object, metadata, plex, poll, assertPlayback } = await season(f, "tv-consolidation");
  const complete = pack("A Work S01 1080p");
  const hash = sourceRow(f.root, complete).infoHash!;
  const priorChecks = plex().length;
  await poll(complete, "Season", "crash");
  expect(app.count("accepted")).toBe(4);
  await assertPlayback(before);
  await app.run("hold-verification");
  expect(app.count("checking")).toBeGreaterThan(0);
  expect(app.count("seed-start")).toBe(0);
  await assertPlayback(before);
  expect(await worker(f.root, "finish", Date.now() + 120_000)).toBeNull();
  const after = active();
  const checks = calls(f.root).filter(call => call.kind === "prefill").map(call => JSON.parse(call.subject));
  expect(checks).toEqual([{hash,bytes:sourceRow(f.root, complete).sizeBytes,downloaded:0,verified:true,
    layout:expect.arrayContaining(complete.members!.map(member => expect.stringContaining(join(complete.path, member.path))))}]);
  expect(calls(f.root).filter(c => c.kind === "seed-start").map(c => c.subject)).toEqual([hash]);
  const identity = async (file: string) => {
    const { dev, ino } = await stat(file, { bigint: true });
    return dev + ":" + ino;
  };
  const shared = new Set(await Promise.all(before.map(copy => identity(object(copy)))));
  for (const path of checks[0].layout) expect(shared.has(await identity(path))).toBe(false);
  expect(after.map(row => row.hash)).toEqual([hash, hash, hash]);
  expect(new Set(after.map(row => row.transfer)).size).toBe(1);
  expect(new Set(after.map(row => row.owner)).size).toBe(1);
  expect(plex().length).toBe(priorChecks + 3);
  await assertPlayback(after);
  for (const [i, copy] of before.entries()) {
    expect(after[i]!.version).not.toBe(copy.version);
    expect((await readFile(object(copy))).equals(await readFile(join(f.root, singles[i]!.file)))).toBe(true);
  }
  await poll(pack("A Work S01E01-E03 WEB 1080p", [0, 1, 2]), "Another");
  await assertPlayback(after);
  expect(app.count("accepted")).toBe(4);
  expect(app.count("add-request")).toBe(4);
  expect(app.count("file-list")).toBe(metadata + 1);
  expect(offline).not.toHaveBeenCalled();
  await app.save({ before, after });
}, 45_000);

test("Partial or lower quality season packs cannot displace working episodes", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, before, metadata, poll, assertPlayback } = await season(f, "tv-consolidation-rejected");
  await poll(pack("A Work S01E01-E02 1080p", [0, 1]), "Partial");
  await assertPlayback(before);
  await poll(pack("A Work S01 720p"), "Weaker");
  await assertPlayback(before);
  expect(app.count("file-list")).toBe(metadata);
  await poll(pack("A Work S01E01-E03 1080p", [0, 2]), "Missing");
  expect(app.count("file-list")).toBe(metadata + 1);
  await assertPlayback(before);
  expect(app.count("accepted")).toBe(3);
  expect(offline).not.toHaveBeenCalled();
  await app.save({ before });
}, 45_000);

test("A same-size pack that fails local piece verification never starts or displaces playback", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, before, poll, assertPlayback } = await season(f, "tv-consolidation-mismatch");
  const different = await readFile(join(f.root, singles[0]!.file));
  different[different.length - 1] = different.at(-1)! ^ 1;
  await writeFile(join(f.root, "other.mkv"), different);
  const row = pack("A Work S01 1080p", [0, 1, 2]);
  row.members![0]!.file = "other.mkv";
  await poll(row, "WrongBytes");
  const checks = calls(f.root).filter(call => call.kind === "prefill").map(call => JSON.parse(call.subject));
  expect(checks).toEqual([expect.objectContaining({hash:sourceRow(f.root, row).infoHash,
    bytes:sourceRow(f.root, row).sizeBytes,downloaded:0,verified:false})]);
  expect(app.count("seed-start")).toBe(0);
  expect(app.count("add-request")).toBe(4);
  const hashes = [...before.map(copy => copy.hash),sourceRow(f.root, row).infoHash!].sort();
  const registered = () => app.sql("SELECT native_id FROM lifecycle_transfers ORDER BY native_id").flat();
  expect(registered()).toEqual(hashes);
  await app.run();
  expect(registered()).toEqual(hashes);
  expect(app.count("seed-start")).toBe(0);
  expect(app.count("add-request")).toBe(4);
  await assertPlayback(before);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before});
}, 45_000);

test("An episode added to the catalog after consolidation starts from its own RSS release without replacing the pack", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const { app, active, poll, assertPlayback, request, plex } = await season(f, "tv-consolidation-late");
  const complete = pack("A Work S01E01-E03 1080p");
  await poll(complete, "FirstThree");
  const after = active();
  expect(after.map(row => row.hash)).toEqual(Array(3).fill(sourceRow(f.root, complete).infoHash));
  await assertPlayback(after);
  const late: Offering = { title:"A Work S01E04 1080p",media:"tv",file:"video.mkv",
    path:"A Work S01E04 1080p.mkv",visible:false };
  const entry = app.tv.entry();
  entry.episodes.push({key:"tvdb:7005",title:"Fourth",airDate:"2020-01-04",runtimeMinutes:24,
    numbering:[{scheme:"tvdb:aired",season:1,episode:4,absolute:null,source:"verified-catalog"}]});
  await writeFile(join(f.root, "tv-catalog.json"), JSON.stringify(entry));
  // Only the native catalog timer fires. The viewer makes no second request.
  const next = new Map<JobName,number>(JOB_TYPES.map(type => [type,Number.MAX_SAFE_INTEGER]));
  next.delete("tv_sync");
  const searches = app.count("search");
  scheduleTick(bindSchedule(f.db)(f.settings,false), next, Date.now());
  await app.run();
  expect(app.count("catalog-refresh")).toBe(1);
  expect(app.count("search")).toBe(searches);
  const items = f.repo.tv.requestedEpisodeIds(request.requestId);
  expect(items).toHaveLength(4);
  expect(active()).toEqual(after);
  expect(app.count("add-request")).toBe(4);
  await poll(late, "Fourth");
  const current = active();
  expect(current.slice(0,3)).toEqual(after);
  expect(current[3]).toMatchObject({item:"tv:"+request.targetId+":"+items[3],hash:sourceRow(f.root, late).infoHash});
  expect(app.count("add-request")).toBe(5);
  expect(app.count("prefill")).toBe(1);
  expect(plex().filter(p => p.includes(" - S01E04 - "))).toHaveLength(1);
  const view = await app.rpc("tv.myRequest", { requestId: request.requestId });
  expect(view.request.availableEpisodes).toBe(4);
  expect(offline).not.toHaveBeenCalled();
  await app.save({after,current});
}, 45_000);
