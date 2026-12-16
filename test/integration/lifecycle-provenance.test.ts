import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration, openDatabase } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { backfillFileProofs } from "../../src/db/lifecycle/file-proofs";
import { crossSeedCommandHash, crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { readTvRetentionInventory } from "../../src/media/tv-retention-query";
import { BooksRepo } from "../../src/repo";
import { reusableTvSources } from "../../src/tv/source-reuse";
import { seedJob } from "../fixtures/jobs";

type Storage = "fresh" | "converted" | "convert after import";

function database(storage: Storage) {
  if (storage === "fresh") return openDatabase(":memory:");
  const db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  if (storage === "converted") convertApplication(db);
  return db;
}

function pack(db: Database) {
  const repo = new BooksRepo(db);
  const settings = repo.ensureSettings();
  settings.tv.managedRoot = "/fixture/tv";
  repo.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer", isAdmin: false });
  const entry = {
    key: "tvdb:100", tvdbId: 100, tmdbId: null, title: "Fixture", aliases: [], year: 2020, anime: false, relations: [],
    episodes: [1, 2].map(episode => ({
      key: "tvdb:" + (100 + episode), title: "Episode " + episode, airDate: "2020-01-01", runtimeMinutes: 42,
      numbering: [{ scheme: "tvdb:aired", season: 1, episode, absolute: null }],
    })),
  };
  const { targetId, requestId, episodeIds } = repo.tv.request(user.id, entry, defaultVideoQualityPolicy,
    entry.episodes.map(ep => ep.key));
  const key = { namespace: "tv-target" as const, id: String(targetId) };
  repo.retention.request(key, { expectedRevision: 0, reason: "Fixture request" });
  const ref = { clientId: "transmission:" + crypto.randomUUID(), nativeId: "a".repeat(40) };
  const location = { rootId: "tv", relativePath: crypto.randomUUID() };
  const manifest = { infoHash: ref.nativeId, name: "Pack", size: 200,
    files: episodeIds.map(id => ({ path: "Pack/" + id + ".mkv", size: 100 })) };
  const files = episodeIds.map(episodeId => {
    const id = crypto.randomUUID();
    return { id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 100, probe: {}, episodeIds: [episodeId] };
  });

  function adopt(index: number, offerKey: string, evidence: object = {}) {
    const file = files[index]!;
    const { acquisition } = repo.tv.startAcquisition(targetId, "initial", acquisitionId =>
      seedJob(repo, { type: "tv_acquire", payload: { acquisitionId }, status: "succeeded" }).id,
      requestId, file.episodeIds);
    const torrentId = repo.tv.bindDownload(acquisition.id, ref, location, offerKey);
    const source = { ref, location, offerKey, manifest, title: "Pack", provider: "fixture", ...evidence };
    const versionId = repo.tv.recordVersion(acquisition.id, {
      identityVerified: true, selectedOfferKey: offerKey, source,
      plan: { files: [{ fileIndex: index, episodeIds: file.episodeIds }] },
    }, [file]);
    const revision = repo.tv.target(targetId)!.revision;
    repo.tv.stagePublication(targetId, versionId, revision);
    repo.tv.promotePublication(targetId, versionId, revision);
    repo.tv.clearPublication(targetId, versionId);
    repo.tv.finishAcquisition(acquisition.id);
    return { versionId, torrentId, acquisitionId: acquisition.id };
  }

  function seed(sourceId: string) {
    const scope = { media: "tv" as const, targetId };
    const operationId = crypto.randomUUID();
    const record = repo.reserveReuseTorrent({ ...ref, nativeId: "b".repeat(40) },
      { rootId: "tv", relativePath: crypto.randomUUID() }, "mirror", scope, operationId);
    const command = crossSeedCommandSchema.parse({ scope, operationId, releaseId: 1 });
    const job = seedJob(repo, { type: "torrent_reuse", payload: { operationId }, status: "succeeded" });
    repo.crossSeed.recordOutcome({ command, commandHash: crossSeedCommandHash(command), jobId: job.id, createdAt: job.created_at },
      { kind: "seeding", reason: "Fixture mirror", torrentId: record.id, at: job.created_at }, [sourceId]);
    return record.id;
  }

  return { repo, targetId, key, ref, files, manifest, adopt, seed };
}

for (const storage of ["fresh", "converted", "convert after import"] as const) {
  test(`retention sees a seed recorded before adoption of a canonical pack member (${storage})`, () => {
    using db = database(storage);
    const f = pack(db);
    f.adopt(0, "first");
    const late = f.files[1]!.id;
    const mirror = f.seed(late);
    if (storage !== "convert after import") {
      expect(db.query("SELECT pending_file FROM lifecycle_seed_files WHERE file_id IS NULL").values()).toEqual([["managed:" + late]]);
      expect(db.query("SELECT file_id FROM lifecycle_transfer_files WHERE transfer_id=?").all("torrent:" + mirror)).toEqual([]);
    }
    f.adopt(1, "first");
    if (storage === "convert after import") convertApplication(db);
    expect(db.query("SELECT file_id,transfer_id FROM lifecycle_seed_consumers").values()).toEqual([[late, "torrent:" + mirror]]);
    const inventory = readTvRetentionInventory(db, { targetId: f.targetId, scheme: "tvdb:aired", seasonNumber: 1 });
    expect(inventory.files.find(file => file.id === late)?.references).toBe("shared");
    expect(inventory.files.find(file => file.id !== late)?.references).toBe("verified-unshared");
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  });

  test(`a second TV offer for the same registration retains its own source and loss recovery (${storage})`, async () => {
    using db = database(storage);
    const f = pack(db);
    const first = f.adopt(0, "first");
    const second = f.adopt(1, "second");
    if (storage === "convert after import") convertApplication(db);
    expect(second.torrentId).toBe(first.torrentId);
    expect(db.query("SELECT offer_key FROM torrent_keys").values()).toEqual([["first"]]);
    expect(db.query("SELECT * FROM lifecycle_origin_holds").all()).toEqual([]);
    expect(f.repo.tv.versionSources(f.targetId).map(row => row.downloads.map(d => d.offer_key)))
      .toEqual([["second"], ["first"]]);
    const reuse = await reusableTvSources(f.repo, f.targetId, first.acquisitionId, f.files[0]!.episodeIds);
    expect(reuse.sources.map(row => row.source.offerKey)).toEqual(["second"]);
    f.repo.contentLoss.invalidate(f.key, 2, [f.files[1]!.id], crypto.randomUUID());
    expect(f.repo.contentLoss.retryDownloads(f.key)).toEqual([{ offer_key: "second", native_id: f.ref.nativeId }]);
    expect(db.query("SELECT release_id FROM lifecycle_version_releases WHERE version_id=?").values("tv:" + second.versionId))
      .toEqual([["offer:second"]]);
    db.run("DELETE FROM lifecycle_version_releases WHERE version_id=?", ["tv:" + second.versionId]);
    expect(f.repo.contentLoss.retryDownloads(f.key)).toEqual([]);
    expect(f.repo.tv.versionDownloads(second.versionId, second.acquisitionId)).toEqual([]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  });
}

test.each(["hash", "offer", "location", "original offer", "original location"])("contradictory TV %s evidence blocks reuse", fault => {
  using db = database("fresh");
  const f = pack(db);
  f.adopt(0, "first");
  const second = f.adopt(1, fault === "original location" ? "first" : "second",
    fault === "original offer" ? { offerKey: "first" }
    : fault === "hash" ? { manifest: { ...f.manifest, infoHash: "c".repeat(40) } }
    : fault === "offer" ? { offerKey: "unrelated" } : { location: { rootId: "tv", relativePath: "elsewhere" } });
  expect(f.repo.tv.versionDownloads(second.versionId, second.acquisitionId)).toEqual([]);
  expect(db.query("SELECT version_id FROM lifecycle_origin_holds").values()).toEqual([["tv:" + second.versionId]]);
});

test("shared-install backfill repairs held TV aliases without rewriting independent seed consumers", () => {
  using db = database("converted");
  const f = pack(db);
  const first = f.adopt(0, "first");
  const late = f.files[1]!.id;
  const mirror = f.seed(late);
  const second = f.adopt(1, "second");
  const held = "tv:" + second.versionId;
  // Restore the pre-fix projection, retaining the original facts and seed receipt.
  db.run("DELETE FROM lifecycle_version_transfers WHERE version_id=?", [held]);
  db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES(?,?,?)", [held, f.ref.clientId, f.ref.nativeId]);
  db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES(?,NULL,NULL)", ["tv:" + first.versionId]);
  const links = () => db.query("SELECT file_id,transfer_id FROM lifecycle_seed_consumers").values();
  const downloads = () => f.repo.tv.versionDownloads(second.versionId, second.acquisitionId);
  expect(() => db.transaction(() => {
    backfillFileProofs(db);
    expect(links()).toEqual([[late, "torrent:" + mirror]]);
    expect(downloads()).toHaveLength(1);
    throw new Error("Abort upgrade");
  })()).toThrow("Abort upgrade");
  expect(links()).toEqual([[late, "torrent:" + mirror]]);
  expect(downloads()).toEqual([]);

  for (let i = 0; i < 2; i++) {
    db.transaction(() => backfillFileProofs(db))();
    expect(links()).toEqual([[late, "torrent:" + mirror]]);
    expect(downloads()).toMatchObject([{ id: first.torrentId, offer_key: "second" }]);
    expect(db.query("SELECT version_id,client_id,native_id FROM lifecycle_origin_holds").all())
      .toEqual([{ version_id: "tv:" + first.versionId, client_id: null, native_id: null }]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  }
});
