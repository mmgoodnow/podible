import { registerVideo, stageVideo } from "../fixtures/video-state";
import { forTorrentRetirement } from "../fixtures/inputs";
import { promises as fs } from "node:fs";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { assertTorrentDatabaseWritable } from "../../src/db/torrent-records";
import { TorrentRetirement } from "../../src/media/torrent-retirement";
import { MINIMUM_SEED_SECONDS } from "../../src/media/torrent-stewardship-types";
import { testWorker } from "../fixtures/native-worker";
import { publishSharedVersion } from "../fixtures/shared-version";
import { setJob } from "../fixtures/jobs";
import { packFixture as fixture } from "../fixtures/pack-retirement";

test("at 30 actual seed days, retire only the exact displaced daemon record and retain files, selected views and history", async () => {
  const s = await fixture();
  try {
    const bindings = s.repo.tv.downloads(s.targetId), selected = s.repo.tv.activeEpisodes(s.targetId);
    expect(await s.execute()).toMatchObject({ status: "retired", intent: { recordOnly: true, filesDeleted: false } });
    expect(s.removes).toEqual([{ ids: [s.old[0]!.record.id], "delete-local-data": false }]);
    expect(s.records.has(s.pack.ref.nativeId)).toBe(true);
    expect(s.repo.tv.downloads(s.targetId)).toEqual(bindings);
    expect(s.repo.tv.activeEpisodes(s.targetId)).toEqual(selected);
    expect(() => assertTorrentDatabaseWritable(s.db, { clientId: s.old[0]!.ref.clientId, infoHash: s.old[0]!.ref.nativeId })).toThrow("retiring or retired");
    await s.unchanged();
  } finally { await s.close(); }
});

test.each([0,1])("retiring both singles starting at %i preserves the selected pack and every file", async first => {
  const s = await fixture();
  try {
    const selected = s.repo.tv.activeEpisodes(s.targetId);
    for (const index of [first,1-first]) {
      expect(await s.execute({},s.locator(index))).toMatchObject({status:"retired"});
      expect(s.removes.at(-1)).toEqual({ids:[s.old[index]!.record.id],"delete-local-data":false});
      expect(s.records.has(s.pack.ref.nativeId)).toBe(true);
      expect(s.repo.tv.activeEpisodes(s.targetId)).toEqual(selected);
      await s.unchanged();
    }
    expect(s.removes).toHaveLength(2);
  } finally { await s.close(); }
});

test("a live writer after a long job history blocks pack retirement only until it finishes", async () => {
  const s = await fixture();
  try {
    const writer = s.repo.jobs.transaction(() => {
      const jobs = Array.from({length:105},() => {
        const job = s.repo.jobs.schedule({type:"metadata_hydration"});
        s.db.run("UPDATE operations SET acquisition_id=? WHERE receipt=?",["tv:" + s.old[0]!.acquisitionId,job.id]);
        return job.id;
      });
      for (const job of jobs.slice(0,-1)) setJob(s.repo.jobs,job,{status:"succeeded"});
      return jobs.at(-1)!;
    });
    expect(await s.execute()).toMatchObject({status:"blocked"});
    expect(s.removes).toEqual([]);
    setJob(s.repo.jobs,writer,{status:"succeeded"});
    expect(await s.execute()).toMatchObject({status:"retired"});
    expect(s.removes).toHaveLength(1);
  } finally { await s.close(); }
});

test.each(["unknown source","partial source","cross-seeded file","shared file","stale claim","seed time","tracker timeout","missing trackers"])("shared retirement blocks %s despite matching old receipts", async fault => {
  const s = await fixture();
  try {
    const displaced = s.old[0]!;
    const version = "tv:" + displaced.versionId;
    if (fault === "shared file") {
      publishSharedVersion(s.db, displaced.files[0]!.id);
      // Another published item owns these bytes without a known torrent origin.
      expect(s.db.run("DELETE FROM lifecycle_version_origins WHERE version_id='mix:1'").changes).toBe(1);
      s.db.run("DELETE FROM lifecycle_file_sources WHERE version_id='mix:1'");
    }
    if (fault === "unknown source") expect(s.db.run("DELETE FROM lifecycle_version_origins WHERE version_id=?",[version]).changes).toBe(1);
    if (fault === "partial source") expect(s.db.run("DELETE FROM lifecycle_file_sources WHERE version_id=? AND file_id=?",
      ["tv:" + s.pack.versionId,"managed:" + s.pack.files[0]!.id]).changes).toBeGreaterThan(0);
    if (fault === "cross-seeded file") s.db.run("INSERT INTO lifecycle_seed_files(transfer_id,file_id,acquisition_id) VALUES(?,?,NULL)",
      ["torrent:" + s.pack.torrentId,"managed:" + displaced.files[0]!.id]);
    if (fault === "stale claim") s.db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES(?,?,?)",
      ["tv:" + s.pack.versionId,displaced.ref.clientId,displaced.ref.nativeId]);
    if (fault === "seed time") displaced.record.secondsSeeding--;
    if (fault === "tracker timeout") (displaced.record.trackerStats as {lastAnnounceTimedOut:boolean}[])[0]!.lastAnnounceTimedOut = true;
    if (fault === "missing trackers") displaced.record.trackerStats = [];
    expect(await s.execute()).toMatchObject({ status: "blocked" });
    expect(s.removes).toEqual([]);
    await s.unchanged();
  } finally { await s.close(); }
});

test.each(["underage", "seed unknown", "candidate membership", "pack partial", "Plex missing", "selection changed", "source relinked",
  "admission occupied", "other acquisition", "album asset", "pending publication", "pack writer"])("fail closed: %s", async fault => {
  const s = await fixture();
  try {
    const one = s.old[0]!;
    if (fault === "underage") one.record.secondsSeeding = MINIMUM_SEED_SECONDS - 1;
    if (fault === "seed unknown") Object.assign(one.record, { secondsSeeding: null });
    if (fault === "candidate membership") one.record.files[0]!.name = "not-the-recorded-episode.mkv";
    if (fault === "pack partial") s.pack.record.haveValid--;
    if (fault === "Plex missing") s.plex(false);
    if (fault === "selection changed") s.db.query("UPDATE lifecycle_publications SET version_id=? WHERE item_id=? AND status='active'")
      .run("tv:" + one.versionId, `tv:${s.targetId}:${s.episodeIds[0]}`);
    if (fault === "source relinked") {
      const link = path.join(one.record.downloadDir, one.record.files[0]!.name);
      await fs.unlink(link); await fs.symlink(path.join(s.roots.contentRoot, s.pack.files[0]!.relativePath), link);
    }
    if (fault === "admission occupied") s.repo.jobs.transaction(() => s.repo.registrations.admit({ clientId: one.ref.clientId, infoHash: one.ref.nativeId }, randomUUID()));
    if (fault === "other acquisition") registerVideo(s.repo.tv, s.pack.acquisitionId, one.ref, one.location, one.offerKey);
    if (fault === "album asset") s.db.query("INSERT INTO lifecycle_transfer_custody(transfer_id,work_id,created_at) VALUES('torrent:'||?,'book:'||?,?)")
      .run(one.torrentId, 123, new Date().toISOString());
    if (fault === "pending publication") stageVideo(s.repo.tv, s.targetId, one.versionId);
    if (fault === "pack writer") s.pack.record.fileStats[0]!.wanted = true;
    if (fault === "seed unknown") await expect(s.execute()).rejects.toThrow();
    else expect(await s.execute()).toMatchObject({ status: "blocked" });
    expect(s.removes).toEqual([]);
    expect(new TorrentRetirement(forTorrentRetirement(s.repo)).pending()).toEqual([]);
  } finally { await s.close(); }
}, 20_000);

test("post-intent Plex loss and final Transmission seed regression are both blocked", async () => {
  const s = await fixture();
  try {
    expect(await s.execute({ afterCheckpoint: async stage => { if (stage === "dispatch-committed") s.plex(false); } })).toMatchObject({ status: "aborted" });
    expect(s.removes).toEqual([]);
    s.plex(true);
    const hash = s.old[0]!.ref.nativeId;
    let armed = false;
    s.beforeRead(id => { if (armed && id === hash) s.old[0]!.record.secondsSeeding--; });
    expect(await s.execute({ afterCheckpoint: async stage => { if (stage === "dispatch-committed") armed = true; } })).toMatchObject({ status: "aborted" });
    expect(new TorrentRetirement(forTorrentRetirement(s.repo)).pending()).toEqual([]);
    expect(s.removes).toEqual([]);
    await s.unchanged();
  } finally { await s.close(); }
});

test.each([true, false])("lost acknowledgement across process and daemon restart (remove took effect: %s)", async effect => {
  const s = await fixture();
  try {
    const input = s.locator(), ref = { clientId: input.clientId, infoHash: input.infoHash };
    s.loseAck(effect);
    expect(await s.execute({}, input)).toMatchObject({ status: "pending", intent: { phase: "uncertain" } });
    expect(() => assertTorrentDatabaseWritable(s.db, ref)).toThrow();
    s.restart(); s.plex(false); // Absence reconciliation must not depend on the now-unavailable pack proof.
    const db = openDatabase(s.dbPath), repo = testStores(db);
    try {
      const service = new TorrentRetirement(forTorrentRetirement(repo), s.adapters);
      if (effect) expect(await service.execute(s.context(repo), s.job, input)).toMatchObject({ status: "retired" });
      else {
        await expect(service.execute(s.context(repo), s.job, input)).rejects.toThrow("session/record changed");
        expect(service.intent(input.operationId)?.phase).toBe("uncertain");
      }
      expect(() => assertTorrentDatabaseWritable(db, ref)).toThrow();
      expect(s.removes).toHaveLength(1);
      await s.unchanged();
    } finally { db.close(); }
  } finally { await s.close(); }
});

test("dispatcher discovers an eligible later candidate on a books observation page after runtime restart", async () => {
  const s = await fixture();
  try {
    s.old[0]!.record.secondsSeeding = 0;
    const context = { db: s.repo.db, getSettings: () => s.repo.settings.ensureSettings(), onLog() {},
      stewardshipAdapters: { connection: null, retirement: s.adapters } };
    for (const index of [0, 1]) {
      const job = index === 0 ? s.job : s.repo.jobs.schedule({ type: "torrent_stewardship_collect", maxAttempts: 1 });
      const runtime = await testWorker(context);
      try {
        const until = Date.now() + 6000;
        while (s.repo.jobs.getJob(job.id)?.status !== "succeeded") {
          await runtime.reconcile();
          if (Date.now() > until) throw new Error(`Maintenance job did not finish: ${s.repo.jobs.getJob(job.id)?.error}`);
          await Bun.sleep(20);
        }
      } finally { await runtime.stop(); }
      expect(s.removes).toHaveLength(index);
    }
    expect(s.removes).toEqual([{ ids: [s.old[1]!.record.id], "delete-local-data": false }]);
    await s.unchanged();
  } finally { await s.close(); }
}, 15_000);
