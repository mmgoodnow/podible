import { forStateWrite } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { adoptContentFile } from "../../src/media/content-store";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { tvRetirementSource } from "../../src/tv/retirement-source";
import type { PublicationGuard } from "../../src/media/publication";
import { publishTvVersion, tvRoots } from "../../src/tv/publication";
import type { TvSource } from "../../src/tv/source-reuse";
import type { TvCatalogEntry } from "../../src/tv/types";

const clientId = `transmission:${randomUUID()}`;
const fingerprint = "a".repeat(64);
const catalog: TvCatalogEntry = {
  key: "tvdb:100", tvdbId: 100, tmdbId: 200, title: "Fixture Season", aliases: [], year: 2020, anime: false, relations: [],
  episodes: [301, 302, 303, 304].map((id, index) => ({ key: `tvdb:${id}`, title: `Episode ${index + 1}`,
    airDate: "2020-01-01", runtimeMinutes: 42, numbering: [{ scheme: "tvdb:aired", season: index < 3 ? 1 : 2, episode: index < 3 ? index + 1 : 1, absolute: index + 1 }],
  })),
};

const library = { scan: async () => {}, verify: async () => true };
type SourceFault = "legacy" | "unbound" | "wrong-location" | "extra-member" | "wrong-index" | "foreign-client";

async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-pack-nomination-")));
  const dbPath = path.join(root, "app.sqlite");
  const db = openDatabase(dbPath);
  const repo = testStores(db);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "tv-pack-nomination", username: "viewer", isAdmin: false });
  const request = repo.tv.request(user.id, catalog, defaultVideoQualityPolicy, catalog.episodes.map(ep => ep.key));
  const { targetId, requestId, episodeIds } = request;
  const roots = tvRoots(root, "/data/views/plex/tv");
  await prepareVideoStorage(forStateWrite(repo), roots.contentRoot);

  async function makeVersion(coverage: number[][], options: { pack?: true; ordinary?: true; fault?: SourceFault } = {}) {
    const sourceRoot = path.join(path.dirname(roots.contentRoot),"downloads",randomUUID());
    await fs.mkdir(sourceRoot,{recursive:true});
    const acquisition = repo.jobs.admit({ kind: "tv", requestId, reason: options.pack && !options.ordinary ? "upgrade" : "initial" }).primary!.acquisition;
    if (options.pack) repo.tv.decision(acquisition.key!, { seasonPromotion: { season: 1, revision: revision(), fingerprint, episodeIds: coverage.flat() } });
    const ref = { clientId: options.fault === "foreign-client" ? `transmission:${randomUUID()}` : clientId,
      nativeId: createHash("sha1").update(sourceRoot).digest("hex") };
    const offerKey = `offer:${ref.nativeId}`;
    const location = { rootId: "tv" as const, relativePath: path.basename(sourceRoot) };
    // This attempt is never the recorded source, even when it is the only binding.
    repo.tv.bindDownload(acquisition.key!, { clientId, nativeId: createHash("sha1").update(`${sourceRoot}-sibling`).digest("hex") },
      { ...location, relativePath: `${location.relativePath}-sibling` }, "sibling-offer");
    const torrentId = options.fault === "unbound" ? null : repo.tv.bindDownload(acquisition.key!, ref, location, offerKey);
    const files = [], manifestFiles: TvSource["manifest"]["files"] = [];
    for (const [index, episodeIds] of coverage.entries()) {
      const name = `episode-${index + 1}.mkv`, sourcePath = path.join(sourceRoot, name);
      const bytes = Buffer.from(`fixture episode ${episodeIds.join(",")}`);
      await fs.writeFile(sourcePath, bytes);
      const stored = await adoptContentFile({ contentRoot: roots.contentRoot, sourceRoot, sourcePath, fileId: randomUUID(), expectedSize: bytes.length });
      const { size, mtimeMs, ctimeMs, dev: device, ino: inode } = await fs.stat(sourcePath);
      files.push({ ...stored, episodeIds, probe: {} });
      manifestFiles.push({ path: name, size, identity: { mtimeMs, ctimeMs, device, inode } });
    }
    if (options.fault === "extra-member") manifestFiles.push({ ...manifestFiles[0]!, path: "extra.mkv" });
    const source: TvSource = { ref, location: options.fault === "wrong-location" ? { ...location, relativePath: "wrong-layout" } : location,
      offerKey, title: "Fixture", provider: "fixture", manifest: { infoHash: ref.nativeId, name: "Fixture",
        size: manifestFiles.reduce((sum, file) => sum + file.size, 0), files: manifestFiles } };
    const plan = { files: coverage.map((episodeIds, index) => ({ fileIndex: options.fault === "wrong-index" ? 99 : index, episodeIds })) };
    const versionId = repo.tv.recordVersion(acquisition.key!, { identityVerified: true, plan,
      ...(options.fault === "legacy" ? {} : { source }) }, files);
    repo.tv.finishAcquisition(acquisition.key!);
    return { versionId, acquisitionId: acquisition.key!, torrentId, source, files };
  }

  const revision = () => repo.tv.target(targetId)!.revision;
  const publish = (versionId: number, opts: Partial<Pick<Parameters<typeof publishTvVersion>[0], "guard" | "library" | "assertActive" | "pendingIsExpected">> = {}) =>
    publishTvVersion({ repo: repo.tv, targetId, roots, library, versionId, ...opts });
  const guard = (): PublicationGuard => ({ expectedRevision: revision(), validate: () => {}, verifyRoster: async () => true });
  const read = (versionId: number) => repo.tv.activeEpisodes(targetId).filter(row=>row.version_id===versionId);
  const previous = async (fault?: SourceFault) => {
    const old: Awaited<ReturnType<typeof makeVersion>>[] = [];
    for (const [index, episodeId] of episodeIds.entries()) {
      const version = await makeVersion([[episodeId]], { fault: index === 0 ? fault : undefined });
      await publish(version.versionId);
      old.push(version);
    }
    return old;
  };
  return { dbPath, db, repo, targetId, requestId, roots, episodeIds, revision, makeVersion, publish, guard, read, previous,
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

test("verified pack publishes without retirement state, survives post-commit interruption and replays once", async () => {
  const s = await fixture();
  try {
    const old = await s.previous();
    const pack = await s.makeVersion([[s.episodeIds[0]!, s.episodeIds[1]!], [s.episodeIds[2]!]], { pack: true });
    const guard = s.guard();
    const before = s.repo.tv.downloads(s.targetId);
    const payloads = await Promise.all([...old, pack].flatMap(v => v.files).map(async file => {
      const absolute = path.join(s.roots.contentRoot, file.relativePath);
      return { absolute, bytes: await fs.readFile(absolute), inode: (await fs.stat(absolute)).ino };
    }));
    await expect(s.publish(pack.versionId, { guard, assertActive: () => {
      if (s.read(pack.versionId).length && !s.repo.tv.publications().length) throw new Error("interrupted after commit");
    } })).rejects.toThrow("interrupted after commit");
    expect(s.revision()).toBe(guard.expectedRevision + 1);

    const expected = s.repo.tv.activeEpisodes(s.targetId);
    const reopened = openDatabase(s.dbPath);
    reopened.exec("PRAGMA query_only=ON");
    try { expect(testStores(reopened).tv.activeEpisodes(s.targetId)).toEqual(expected); }
    finally { reopened.close(); }
    await expect(s.publish(pack.versionId, { guard: { ...guard, verifyRoster: async () => { throw new Error("unexpected replay verify"); } } })).resolves.toBe(true);
    expect(s.db.query("SELECT 1 FROM app_state WHERE key LIKE 'tv-pack-retirement:%'").all()).toEqual([]);
    expect(s.repo.tv.downloads(s.targetId)).toEqual(before);
    expect(s.repo.tv.activeEpisodes(s.targetId).map(row => row.version_id)).toEqual([pack.versionId, pack.versionId, pack.versionId, old[3]!.versionId]);
    for (const payload of payloads) {
      expect(await fs.readFile(payload.absolute)).toEqual(payload.bytes);
      expect((await fs.stat(payload.absolute)).ino).toBe(payload.inode);
    }
  } finally { await s.close(); }
});

test("pending Plex, rejected roster, and a transaction rollback leave the selection alone", async () => {
  const s = await fixture();
  try {
    await s.previous();
    const selected = s.repo.tv.activeEpisodes(s.targetId);
    const pack = await s.makeVersion(s.episodeIds.slice(0, 3).map(id => [id]), { pack: true });
    const guard = s.guard();
    await expect(s.publish(pack.versionId, { guard, pendingIsExpected: true, library: { ...library, verify: async () => false } })).resolves.toBe(false);
    expect(s.read(pack.versionId)).toHaveLength(0);
    await expect(s.publish(pack.versionId, { guard: { ...guard, verifyRoster: async () => false } })).rejects.toThrow("roster changed");
    expect(s.read(pack.versionId)).toHaveLength(0);
    await expect(s.publish(pack.versionId, { guard, assertActive: () => {
      if (s.read(pack.versionId).length) throw new Error("interrupted before commit");
    } })).rejects.toThrow("interrupted before commit");
    expect(s.revision()).toBe(guard.expectedRevision);
    expect(s.repo.tv.activeEpisodes(s.targetId)).toEqual(selected);
    expect(s.repo.tv.publications()).toEqual([]);
    expect(s.read(pack.versionId)).toHaveLength(0);
    await expect(s.publish(pack.versionId, { guard })).resolves.toBe(true);
    expect(s.read(pack.versionId)).toHaveLength(3);
  } finally { await s.close(); }
});

test("invalid legacy source receipts and bindings do not block playback promotion", async () => {
  const s = await fixture();
  try {
    const old = await s.previous();
    s.db.query("UPDATE lifecycle_transfers SET location_json=? WHERE registration_id=?").run("{invalid", old[0]!.torrentId);
    s.db.query("UPDATE tv_version_keys SET facts_json=json_set(facts_json,'$.source.manifest.files',NULL) WHERE id=?").run(old[1]!.versionId);
    const pack = await s.makeVersion(s.episodeIds.slice(0, 3).map(id => [id]), { pack: true });
    await expect(s.publish(pack.versionId, { guard: s.guard() })).resolves.toBe(true);
    expect(s.repo.tv.activeEpisodes(s.targetId).slice(0, 3).map(row => row.version_id)).toEqual(Array(3).fill(pack.versionId));
  } finally { await s.close(); }
});

for (const fault of ["legacy", "unbound", "wrong-location", "extra-member", "wrong-index", "foreign-client"] as const) {
  test(`guarded publication does not legitimize a displaced source with ${fault} provenance`, async () => {
    const s = await fixture();
    try {
      const [old] = await s.previous(fault);
      const pack = await s.makeVersion(s.episodeIds.slice(0, 3).map(id => [id]), { pack: true });
      await expect(s.publish(pack.versionId, { guard: s.guard() })).resolves.toBe(true);
      expect(s.read(pack.versionId)).toHaveLength(3);
      const source = s.repo.tv.version(old!.versionId);
      const binding = s.repo.movies.torrent(clientId, old!.source.ref.nativeId);
      expect(source && binding && tvRetirementSource(source,binding)).toBeFalsy();
    } finally { await s.close(); }
  });
}

test("Plex verification alone cannot approve a season upgrade", async () => {
  const s = await fixture();
  try {
    await s.previous();
    const selected = s.repo.tv.activeEpisodes(s.targetId);
    const pack = await s.makeVersion(s.episodeIds.slice(0,3).map(id=>[id]),{pack:true});
    await expect(s.publish(pack.versionId)).rejects.toThrow("Selection changed during publication");
    expect(s.repo.tv.activeEpisodes(s.targetId)).toEqual(selected);
    expect(s.read(pack.versionId)).toHaveLength(0);
  } finally { await s.close(); }
});
