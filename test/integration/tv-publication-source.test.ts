import { sealVideoSource, registerVideo, storeVideo, finishVideo } from "../fixtures/video-state";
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
import { tvRoots } from "../../src/tv/publication";
import type { TvSource } from "../../src/tv/source-reuse";
import type { TvCatalogEntry } from "../../src/tv/types";

const clientId = `transmission:${randomUUID()}`;
const catalog: TvCatalogEntry = {
  key: "tvdb:100", tvdbId: 100, tmdbId: 200, title: "Fixture Season", aliases: [], year: 2020, anime: false, relations: [],
  episodes: [301, 302, 303, 304].map((id, index) => ({ key: `tvdb:${id}`, title: `Episode ${index + 1}`,
    airDate: "2020-01-01", runtimeMinutes: 42, numbering: [{ scheme: "tvdb:aired", season: index < 3 ? 1 : 2, episode: index < 3 ? index + 1 : 1, absolute: index + 1 }],
  })),
};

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

  async function makeVersion(coverage: number[][], options: { fault?: SourceFault } = {}) {
    const sourceRoot = path.join(path.dirname(roots.contentRoot),"downloads",randomUUID());
    await fs.mkdir(sourceRoot,{recursive:true});
    const acquisition = repo.jobs.admit({ kind: "tv", requestId, reason: "initial" }).primary!.acquisition;
    const ref = { clientId: options.fault === "foreign-client" ? `transmission:${randomUUID()}` : clientId,
      nativeId: createHash("sha1").update(sourceRoot).digest("hex") };
    const offerKey = `offer:${ref.nativeId}`;
    const location = { rootId: "tv" as const, relativePath: path.basename(sourceRoot) };
    // This attempt is never the recorded source, even when it is the only binding.
    registerVideo(repo.tv, acquisition.key!, { clientId, nativeId: createHash("sha1").update(`${sourceRoot}-sibling`).digest("hex") },
      { ...location, relativePath: `${location.relativePath}-sibling` }, "sibling-offer");
    const torrentId = options.fault === "unbound" ? null : registerVideo(repo.tv, acquisition.key!, ref, location, offerKey);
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
    const versionId = storeVideo(repo.tv, acquisition.key!, { identityVerified: true, plan,
      ...(options.fault === "legacy" ? {} : { source }) }, files);
    if (torrentId && options.fault !== "legacy") sealVideoSource(repo.db, "tv:" + versionId, torrentId);
    finishVideo(repo.tv, acquisition.key!);
    return { versionId, acquisitionId: acquisition.key!, torrentId, source, files };
  }

  return { repo, episodeIds, makeVersion,
    close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

// Replacing a version cannot confer retirement authority on its old files.
// Check the actual proof, including a positive control and a sibling binding.
for (const fault of ["intact", "legacy", "unbound", "wrong-location", "extra-member", "wrong-index", "foreign-client"] as const) {
  test(`TV retirement requires the exact recorded source with ${fault} provenance`, async () => {
    const s = await fixture();
    try {
      const old = await s.makeVersion([[s.episodeIds[0]!]], { fault: fault === "intact" ? undefined : fault });
      const version = s.repo.tv.version(old.versionId)!;
      const binding = s.repo.movies.torrent(clientId, old.source.ref.nativeId);
      if (!binding) {
        expect(["unbound", "foreign-client"]).toContain(fault);
        return;
      }
      const proof = tvRetirementSource(version, binding);
      if (fault === "intact") expect(proof).toMatchObject({ torrentId: old.torrentId, versionId: old.versionId });
      else expect(proof).toBeNull();
    } finally { await s.close(); }
  });
}
