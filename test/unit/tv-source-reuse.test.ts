import { publishVideo, registerVideo, sealVideoSource, stageVideo, storeVideo } from "../fixtures/video-state";
import { fileOrigins } from "../../src/db/lifecycle/origins";
import { inspectDownloadMembers } from "../../src/media/download-members";
import { finishFixtureVideo } from "../fixtures/pressure";
import { storedTvAttempt } from "../fixtures/jobs";
import { expect, test } from "bun:test";
import { randomUUID, createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import bencode from "bencode";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { inspectMetainfo } from "../../src/media/metainfo";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { tvSourceSchema } from "../../src/tv/source-reuse";

async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-source-proof-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(db);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "source-proof", username: "reader", isAdmin: false });
  const request = repo.tv.request(user.id, {
    key: "tvdb:1", title: "Fixture season", tvdbId: 1, tmdbId: null, year: 2020, aliases: [], anime: false, relations: [],
    episodes: [1, 2].map((episode) => ({ key: `tvdb:${episode}`, title: `Episode ${episode}`, airDate: "2020-01-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 1, episode, absolute: episode }] })),
  }, defaultVideoQualityPolicy, ["tvdb:1", "tvdb:2"]);
  const acquisition = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial" }).primary!).acquisition;
  const metainfo = new Uint8Array(bencode.encode({ announce: "https://tracker.invalid/private-passkey",
    info: { name: "season", files: [1, 2].map((episode) => ({ length: 1, path: [`episode-${episode}.mkv`] })),
      "piece length": 16384, pieces: createHash("sha1").update("ab").digest() } }));
  const source = tvSourceSchema.parse({ ref: { clientId: "fixture-client", nativeId: inspectMetainfo(metainfo).infoHash },
    location: { rootId: "tv", relativePath: "owned-pack" }, offerKey: "verified-season", title: "Fixture season pack", provider: "Fixture",
    manifest: inspectMetainfo(metainfo) });
  const bind = (hash: string, offerKey: string) => registerVideo(repo.tv, acquisition.id,
    { clientId: "fixture-client", nativeId: hash }, { rootId: "tv", relativePath: "owned-pack" }, offerKey);
  const registration = bind(source.ref.nativeId, source.offerKey);
  function record(withSource: boolean) {
    const version = storeVideo(repo.tv, acquisition.id, {
    identityVerified: true, releaseTitle: source.title, provider: source.provider,
    plan: { files: [{ fileIndex: 0, episodeIds: [request.episodeIds[0]] }] },
    ...(withSource ? { source } : {}),
  }, [{ id: "verified-0", relativePath: "files/0.mkv", sizeBytes: 1, probe: {}, episodeIds: [request.episodeIds[0]!] }]);
    if (withSource) sealVideoSource(db, "tv:" + version, registration);
    return version;
  }
  return { root, db, repo, request, acquisition, source, bind, record,
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

test.each([true, false])("TV file defects respect exact origins and block ambiguous files (source proof: %s)", async withSource => {
  const f = await fixture();
  try {
    const failed = f.bind("a".repeat(40), "failed");
    const actual = f.repo.tv.downloads(f.request.targetId).find(row => row.native_id === f.source.ref.nativeId)!;
    const version = f.record(withSource);
    finishFixtureVideo(f.repo, "tv", f.acquisition.id);
    const admin = f.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    const report = (sourceTorrentId: number) => f.repo.releaseHealth.recordConfirmedNuke(
      { reportId: randomUUID(), sourceTorrentId, reason: "Confirmed bad pack" }, admin.id);
    const blocked = () => f.repo.releaseHealth.isContentFileBlocked("verified-0");
    expect(blocked()).toBe(false);
    report(failed);
    expect(blocked()).toBe(!withSource);
    if (withSource) stageVideo(f.repo.tv, f.request.targetId, version);
    report(actual.id);
    expect(blocked()).toBe(true);
    if (withSource) expect(() => publishVideo(f.repo.tv, f.request.targetId, version,
      f.repo.tv.target(f.request.targetId)!.revision, {verified:f.request.episodeIds.map(id=>"tv:"+f.request.targetId+":"+id)})).toThrow("confirmed defective");
    expect(f.repo.tv.activeEpisodes(f.request.targetId)).toEqual([]);
  } finally { await f.close(); }
});

test("reusable TV source provenance never chooses failed sibling torrent bindings", async () => {
  const f = await fixture();
  try {
    f.bind("a".repeat(40), "failed-import");
    f.bind("b".repeat(40), "stalled-download");
    f.record(true);
    finishFixtureVideo(f.repo, "tv", f.acquisition.id);
    const sources = fileOrigins(f.db,["verified-0"]);
    expect(sources.map(row => [row.native_id,row.offer_key])).toEqual([[f.source.ref.nativeId,"verified-season"]]);
    expect(JSON.stringify(sources)).not.toContain("private-passkey");
  } finally { await f.close(); }
});

test("completed pack evidence rejects same-size source replacement and changed file layouts", async () => {
  const f = await fixture();
  try {
    const directory = path.join(f.root, "downloads", "owned-pack", "season");
    await fs.mkdir(directory, { recursive: true });
    for (const episode of [1, 2]) await fs.writeFile(path.join(directory, `episode-${episode}.mkv`), episode === 1 ? "a" : "b");
    const input = {
      managedRoot: f.root,
      sourceRoot: path.dirname(directory),
      files: f.source.manifest.files.map((file, index) => ({ index, path: path.join(path.dirname(directory),file.path) })),
      manifest: f.source.manifest.files,
    };
    const ids = await inspectDownloadMembers(input);
    expect(ids).toHaveLength(2);
    const recorded = input.manifest.map((file,index) => ({ ...file, identity: ids[index]! }));
    const next = path.join(directory, "replacement.mkv");
    await fs.writeFile(next,"c");
    await fs.rename(next,input.files[1]!.path);
    await expect(inspectDownloadMembers({ ...input, manifest: recorded })).rejects.toThrow("changed");
    input.files[1]!.path = path.join(directory, "renamed.mkv");
    await expect(inspectDownloadMembers(input)).rejects.toThrow("layout");
  } finally { await f.close(); }
});
