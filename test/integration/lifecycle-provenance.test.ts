import { upgradeInstallation } from "../../scripts/prepare-multipart";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication, openDatabase } from "../../src/db";
import { convertAndStart, offlineDatabase } from "../fixtures/offline-lifecycle";
import { crossSeedCommandHash, crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { readTvRetentionInventory } from "../../src/media/tv-retention-query";
import { BooksRepo } from "../../src/repo";
import { reusableTvSources } from "../../src/tv/source-reuse";
import { seedJob } from "../fixtures/jobs";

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
    const command = crossSeedCommandSchema.parse({ scope, operationId, releaseId: 1 });
    const job = seedJob(repo, { type: "torrent_reuse", payload: { operationId }, status: "succeeded" });
    const receipt = { command, commandHash: crossSeedCommandHash(command), jobId: job.id, createdAt: job.created_at };
    repo.crossSeed.saveReceipt(receipt);
    const record = repo.reserveReuseTorrent({ ...ref, nativeId: "b".repeat(40) },
      { rootId: "tv", relativePath: crypto.randomUUID() }, "mirror", scope, operationId);
    repo.crossSeed.recordOutcome(receipt,
      { kind: "seeding", reason: "Fixture mirror", torrentId: record.id, at: job.created_at }, [sourceId]);
    return record.id;
  }

  return { repo, targetId, key, ref, files, manifest, adopt, seed };
}

test("retention sees a seed recorded before adoption of a canonical pack member", () => {
  using db = openDatabase(":memory:");
  const f = pack(db);
  f.adopt(0, "first");
  const late = f.files[1]!.id;
  const mirror = f.seed(late);
  expect(db.query("SELECT pending_file FROM lifecycle_seed_files WHERE file_id IS NULL").values()).toEqual([["managed:" + late]]);
  expect(db.query("SELECT file_id FROM lifecycle_transfer_files WHERE transfer_id=?").all("torrent:" + mirror)).toEqual([]);
  f.adopt(1, "first");
  expect(db.query("SELECT file_id,transfer_id FROM lifecycle_seed_consumers").values()).toEqual([[late, "torrent:" + mirror]]);
  const inventory = readTvRetentionInventory(db, { targetId: f.targetId, scheme: "tvdb:aired", seasonNumber: 1 });
  expect(inventory.files.find(file => file.id === late)?.references).toBe("shared");
  expect(inventory.files.find(file => file.id !== late)?.references).toBe("verified-unshared");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("a second TV offer for the same registration retains its own source and loss recovery", async () => {
  using db = openDatabase(":memory:");
  const f = pack(db);
  const first = f.adopt(0, "first");
  const second = f.adopt(1, "second");
  expect(second.torrentId).toBe(first.torrentId);
  expect(db.query("SELECT offer_key FROM lifecycle_transfers WHERE registration_id IS NOT NULL").values()).toEqual([["first"]]);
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
  expect(f.repo.tv.versionDownloads(second.versionId)).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("offline conversion preserves a pack's offer aliases and independent seed history", async () => {
  using db = offlineDatabase();
  const ref = { clientId: "transmission:" + crypto.randomUUID(), nativeId: "a".repeat(40) };
  const location = { rootId: "tv", relativePath: "pack" };
  const manifest = { infoHash: ref.nativeId, name: "Pack", size: 200,
    files: [1,2].map(id => ({ path: "Pack/" + id + ".mkv", size: 100 })) };
  db.exec(`
    INSERT INTO users(id,provider,provider_user_id,username,created_at,updated_at)
      VALUES(1,'local','viewer','viewer','then','then');
    INSERT INTO tv_entries VALUES(1,'show','{}','then');
    INSERT INTO tv_targets VALUES(1,1,'hd','{}',2,'then');
    INSERT INTO tv_requests(id,target_id,user_id,request_key,created_at) VALUES(1,1,1,'direct','2026-01-01T00:00:00.000Z');
    INSERT INTO retention_resources VALUES('tv-target','1','present','present',1,'then');
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key) VALUES
      (1,'${ref.clientId}','${ref.nativeId}','${JSON.stringify(location)}','first'),
      (2,'${ref.clientId}','${"b".repeat(40)}','{}','mirror');
  `);
  const late = crypto.randomUUID();
  db.run("INSERT INTO cross_seed_file_history VALUES(?,2,'mirror','then')", [late]);
  for (const [id, offerKey] of [[1,"first"],[2,"second"]] as const) {
    const file = id === 2 ? late : crypto.randomUUID();
    const facts = { identityVerified: true, selectedOfferKey: offerKey,
      source: { ref, location, offerKey, manifest, title: "Pack", provider: "fixture" },
      plan: { files: [{ fileIndex: id - 1, episodeIds: [id] }] } };
    db.exec(`
      INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(${id},'ep:${id}','{}','then');
      INSERT INTO tv_entry_episodes VALUES(1,${id});
      INSERT INTO tv_episode_numbering VALUES(1,${id},'tvdb:aired',1,${id},NULL,'fixture');
      INSERT INTO tv_request_episodes VALUES(1,1,${id});
      INSERT INTO tv_acquisitions(id,target_id,request_id,reason,finished_at,created_at)
        VALUES(${id},1,1,'initial','then','then');
      INSERT INTO tv_acquisition_downloads VALUES(${id},1);
      INSERT INTO managed_content_files VALUES('${file}','${file}.mkv',100,'{}','then');
      INSERT INTO tv_versions VALUES(${id},1,1,${id},'${JSON.stringify(facts)}','then');
      INSERT INTO tv_version_files VALUES(${id},1,'${file}',0);
      INSERT INTO tv_version_file_episodes VALUES(${id},'${file}',1,${id});
      INSERT INTO tv_active_episodes VALUES(1,1,${id},${id});
    `);
  }
  convertAndStart(db);
  const repo = new BooksRepo(db);
  expect(db.query("SELECT file_id,transfer_id FROM lifecycle_seed_consumers").values()).toEqual([[late,"torrent:2"]]);
  const inventory = readTvRetentionInventory(db, { targetId: 1, scheme: "tvdb:aired", seasonNumber: 1 });
  expect(inventory.files.find(file => file.id === late)?.references).toBe("shared");
  expect(repo.tv.versionSources(1).map(row => row.downloads.map(d => d.offer_key))).toEqual([["second"],["first"]]);
  expect((await reusableTvSources(repo, 1, 1, [1])).sources.map(row => row.source.offerKey)).toEqual(["second"]);
  const key = { namespace: "tv-target" as const, id: "1" };
  repo.contentLoss.invalidate(key, 2, [late], crypto.randomUUID());
  expect(repo.contentLoss.retryDownloads(key)).toEqual([{ offer_key: "second", native_id: ref.nativeId }]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test.each(["hash", "offer", "location", "original offer", "original location"])("contradictory TV %s evidence blocks reuse", fault => {
  using db = openDatabase(":memory:");
  const f = pack(db);
  f.adopt(0, "first");
  const second = f.adopt(1, fault === "original location" ? "first" : "second",
    fault === "original offer" ? { offerKey: "first" }
    : fault === "hash" ? { manifest: { ...f.manifest, infoHash: "c".repeat(40) } }
    : fault === "offer" ? { offerKey: "unrelated" } : { location: { rootId: "tv", relativePath: "elsewhere" } });
  expect(f.repo.tv.versionDownloads(second.versionId)).toEqual([]);
  expect(db.query("SELECT version_id FROM lifecycle_origin_holds").values()).toEqual([["tv:" + second.versionId]]);
});

test("an adopted TV alias needs its own pair after upgrade even if the original offer remains", () => {
  using db = openDatabase(":memory:");
  const f = pack(db);
  const first = f.adopt(0,"first");
  const second = f.adopt(1,"second");
  db.exec("DROP TABLE lifecycle_source_pairs; DROP TABLE lifecycle_test_demands; UPDATE lifecycle_installation SET revision=33");
  upgradeInstallation(db);
  initializeApplication(db);
  expect(f.repo.tv.versionDownloads(second.versionId)).toMatchObject([{offer_key:"second"}]);
  expect(db.run("DELETE FROM lifecycle_source_pairs WHERE release_id='offer:second'").changes).toBe(1);
  initializeApplication(db);
  expect(f.repo.tv.versionDownloads(second.versionId)).toEqual([]);
  expect(f.repo.tv.versionDownloads(first.versionId)).toMatchObject([{offer_key:"first"}]);
});

test("startup never infers a lost source from held TV aliases or rewrites independent seed consumers", () => {
  using db = openDatabase(":memory:");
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
  const downloads = () => f.repo.tv.versionDownloads(second.versionId);
  for (let i = 0; i < 2; i++) {
    initializeApplication(db);
    expect(links()).toEqual([[late, "torrent:" + mirror]]);
    expect(downloads()).toEqual([]);
    expect(db.query("SELECT version_id FROM lifecycle_origin_holds ORDER BY version_id").values())
      .toEqual([["tv:" + first.versionId], [held]].sort());
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  }
});
