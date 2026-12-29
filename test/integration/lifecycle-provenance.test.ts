import { fileOrigins } from "../../src/db/lifecycle/origins";
import { forReusableTvSources } from "../fixtures/inputs";
import { execFileSync } from "node:child_process";
import { copyFileSync, readFileSync } from "node:fs";
import { mkdtempDisposable } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { archivedWorker } from "../fixtures/application";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication, openDatabase } from "../../src/db";
import { enqueueReuse } from "../../src/runtime/persistence/engine-reuse";
import { seedCommandHash, crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { readTvRetentionInventory } from "../../src/media/tv-retention-query";
import { testStores } from "../fixtures/stores";
import { reusableTvSources } from "../../src/tv/source-reuse";
import { finishFixtureVideo } from "../fixtures/pressure";
import { storedTvAttempt } from "../fixtures/jobs";

function pack(db: Database) {
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.tv.managedRoot = "/fixture/tv";
  repo.settings.updateSettings(settings);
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
    const { acquisition } = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId, reason: "initial", episodes: file.episodeIds }).primary!);
    const torrentId = repo.tv.bindDownload(acquisition.id, ref, location, offerKey);
    const source = { ref, location, offerKey, manifest, title: "Pack", provider: "fixture", ...evidence };
    const versionId = repo.tv.recordVersion(acquisition.id, {
      identityVerified: true, selectedOfferKey: offerKey, source,
      plan: { files: [{ fileIndex: index, episodeIds: file.episodeIds }] },
    }, [file]);
    const revision = repo.tv.target(targetId)!.revision;
    repo.tv.stagePublication(targetId, versionId, revision);
    repo.tv.promotePublication(targetId, versionId, revision, {verified:file.episodeIds.map(id=>"tv:"+targetId+":"+id)});
    repo.tv.clearPublication(targetId, versionId);
    finishFixtureVideo(repo, "tv", acquisition.id);
    return { versionId, torrentId, acquisitionId: acquisition.id };
  }

  function seed(sourceId: string) {
    const scope = { media: "tv" as const, targetId };
    const operationId = crypto.randomUUID();
    const command = crossSeedCommandSchema.parse({ scope, operationId, releaseId: 1 });
    const receipt = enqueueReuse(db, { command, commandHash: seedCommandHash(command), createdAt: new Date().toISOString() });
    const record = repo.reuse.reserveReuseTorrent({ ...ref, nativeId: "b".repeat(40) },
      { rootId: "tv", relativePath: crypto.randomUUID() }, "mirror", scope, operationId);
    repo.crossSeed.recordOutcome(receipt,
      { kind: "seeding", reason: "Fixture mirror", torrentId: record.id, at: receipt.createdAt }, [sourceId]);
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
  const reuse = await reusableTvSources(forReusableTvSources(f.repo), f.targetId, first.acquisitionId, f.files[0]!.episodeIds);
  expect(reuse.sources.map(row => row.source.offerKey)).toEqual(["second"]);
  f.repo.contentLoss.invalidate(f.key, 2, [f.files[1]!.id], crypto.randomUUID());
  expect(fileOrigins(db,[f.files[1]!.id])).toMatchObject([{ offer_key: "second", native_id: f.ref.nativeId }]);
  expect(db.query("SELECT transfer_id,release_id FROM lifecycle_version_origins WHERE version_id=?").values("tv:" + second.versionId))
    .toEqual([["torrent:" + second.torrentId, "offer:second"]]);
  expect(db.run("DELETE FROM lifecycle_version_origins WHERE version_id=?", ["tv:" + second.versionId]).changes).toBe(1);
  expect(fileOrigins(db,[f.files[1]!.id])).toEqual([]);
  expect(f.repo.tv.versionDownloads(second.versionId)).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("offline conversion preserves a pack's offer aliases and independent seed history", async () => {
  await using temp = await mkdtempDisposable(path.join(os.tmpdir(),"pack-"));
  const file = path.join(temp.path,"pack.sqlite");
  const {f,first,late,mirror} = (() => {
    const cwd = archivedWorker(61);
    // Build this same pack twice, with different offer aliases, using the
    // preceding installation's own stores and acquisition dispatcher.
    const source = readFileSync(import.meta.path,"utf8");
    const builder = source.slice(source.indexOf("function pack("),source.indexOf("\ntest("));
    const script = `
      import { openDatabase } from "./src/db";
      import { testStores } from "./test/fixtures/stores";
      import { storedTvAttempt } from "./test/fixtures/jobs";
      import { finishFixtureVideo } from "./test/fixtures/pressure";
      import { enqueueReuse } from "./src/runtime/persistence/engine-reuse";
      import { defaultVideoQualityPolicy } from "@podible/video/quality";
      import { seedCommandHash, crossSeedCommandSchema } from "./src/media/cross-seed-state";
      import { strict as assert } from "node:assert";
      ${builder}
      using db = openDatabase("pack.sqlite");
      const f = pack(db), first = f.adopt(0,"first"), late = f.files[1].id;
      const mirror = f.seed(late);
      assert.equal(f.adopt(1,"second").torrentId,first.torrentId);
      const {targetId,key,files,ref} = f;
      console.log(JSON.stringify({f:{targetId,key,files,ref},first,late,mirror}));
    `;
    const result = execFileSync(process.execPath,["-e",script],{cwd,encoding:"utf8"});
    const facts: {f:Pick<ReturnType<typeof pack>,"targetId"|"key"|"files"|"ref">; first:{acquisitionId:number};
      late:string; mirror:number} = JSON.parse(result);
    copyFileSync(path.join(cwd,"pack.sqlite"),file);
    return facts;
  })();
  using db = openDatabase(file);
  const repo = testStores(db);
  expect(db.query("SELECT file_id,transfer_id FROM lifecycle_seed_consumers").values()).toEqual([[late,"torrent:" + mirror]]);
  const inventory = readTvRetentionInventory(db, { targetId: f.targetId, scheme: "tvdb:aired", seasonNumber: 1 });
  expect(inventory.files.find(file => file.id === late)?.references).toBe("shared");
  expect(repo.tv.versionSources(f.targetId).map(row => row.downloads.map(d => d.offer_key))).toEqual([["second"],["first"]]);
  const reuse = await reusableTvSources(forReusableTvSources(repo), f.targetId, first.acquisitionId, f.files[0]!.episodeIds);
  expect(reuse.sources.map(row => row.source.offerKey)).toEqual(["second"]);
  repo.contentLoss.invalidate(f.key, 2, [late], crypto.randomUUID());
  expect(fileOrigins(db,[late])).toMatchObject([{ offer_key: "second", native_id: f.ref.nativeId }]);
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

test("an adopted TV alias needs its own pair after restart even if the original offer remains", () => {
  using db = openDatabase(":memory:");
  const f = pack(db);
  const first = f.adopt(0,"first");
  const second = f.adopt(1,"second");
  initializeApplication(db);
  expect(f.repo.tv.versionDownloads(second.versionId)).toMatchObject([{offer_key:"second"}]);
  const removePair = () => db.run("DELETE FROM lifecycle_source_pairs WHERE release_id='offer:second'");
  expect(removePair).toThrow("FOREIGN KEY");
  db.exec("PRAGMA foreign_keys=OFF");
  try {
    expect(removePair().changes).toBe(1);
  } finally {
    db.exec("PRAGMA foreign_keys=ON");
  }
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
  expect(db.run("DELETE FROM lifecycle_version_origins WHERE version_id=?", [held]).changes).toBe(1);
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
