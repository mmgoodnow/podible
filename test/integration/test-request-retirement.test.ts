import { requestFixtureSeasons, registerVideo, storeVideo, sealVideoSource, finishVideo } from "../fixtures/video-state";
import { forMovieAdmission, forRequestTvSelection } from "../fixtures/inputs";
import { storedTvAttempt, admittedJob } from "../fixtures/jobs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { expect, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import { testStores } from "../fixtures/stores";
import { promises as fs } from "node:fs";
import path from "node:path";
import { MINIMUM_SEED_SECONDS as minimum } from "../../src/media/torrent-stewardship-types";
import { retirementFixture } from "../fixtures/torrent-retirement";
import { reconcileWithdrawal } from "../fixtures/retirement-sweep";
import { requestSharedItem } from "../fixtures/shared-version";
import { daemonRemovalProof } from "../../src/media/torrent-retirement-transmission";
import { fixtureFacts, fixtureMovie } from "../fixtures/movie-services";
import { DemandStore, InventoryStore, VersionStore } from "@podible/lifecycle/store";
import { fixtureTvEntry, fixtureTvCatalog } from "../fixtures/tv-catalog";
import { requestTvSelection } from "../../src/tv/service";
import { configuredTvCatalog } from "../../src/tv/catalog";
import * as native from "../../src/tv/native";
import { dispatchSync } from "../fixtures/sync-worker";

async function review(f:Awaited<ReturnType<typeof retirementFixture>>) {
  f.db.run("UPDATE lifecycle_test_demands SET created_at=?",[new Date(f.now()-minimum*1000).toISOString()]);
  await f.sweep("screen");
}

test("TV metadata refresh preserves the marker; an explicit re-request adopts the season", async () => {
  const f = await retirementFixture();
  try {
    const { repo } = f, { catalog } = fixtureTvCatalog();
    const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "tester", username: "Tester", isAdmin: true });
    const selection = { tmdbId: 70, seasonNumbers: [1] };
    const request = await requestTvSelection(forRequestTvSelection(repo), catalog, admin.id, selection, { testOnly: true });
    using resolved = spyOn(configuredTvCatalog(repo.settings.ensureSettings()), "resolve").mockImplementation(id => catalog.resolve(id));
    using refresh = spyOn(native, "refreshNativeTvRequests");
    const sync = repo.jobs.schedule({ type: "tv_sync", maxAttempts: 1 });
    await dispatchSync(f.db, { db: repo.db, getSettings: () => repo.settings.ensureSettings() }, sync.id);
    expect(refresh).toHaveBeenCalledTimes(1);
    const result = refresh.mock.results[0]!;
    if (result.type !== "return") throw Error("Native TV refresh did not return");
    expect((await result.value).refreshed).toBe(1);
    expect(repo.testRequests.pending()[0]?.requestId).toBe(request.requestId);
    await expect(requestTvSelection(forRequestTvSelection(repo), catalog, admin.id, selection, { testOnly: true })).rejects.toThrow("existing show");
    await requestTvSelection(forRequestTvSelection(repo), catalog, admin.id, selection);
    expect(repo.testRequests.pending()).toEqual([]);
  } finally { await f.close(); }
});

test.each(["fresh","converted"])("test book waits for actual seeding and reconciles a lost acknowledgement without removing twice (%s)", async layout => {
  const f = await retirementFixture({ testBook: true, frozenSeedSeconds: minimum - 1, converted: layout === "converted" });
  try {
    const now = Date.now() + 50 * 86400_000;
    f.setNow(now);
    const tick = () => f.sweep("books");
    const book = f.repo.testRequests.pending()[0]!;
    await tick();
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(f.removeCount()).toBe(0);
    f.record()!.secondsSeeding = minimum;
    f.record()!.error = 0;
    await tick();
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull(); // Old tracker report.
    const tracker = (f.record()!.trackerStats as Record<string,unknown>[])[0]!;
    Object.assign(tracker,{lastAnnounceTime:Math.floor(now/1000),lastAnnounceSucceeded:true,lastAnnounceResult:"Success"});
    f.record()!.secondsSeeding--;
    await tick();
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull(); // Live tracker but still under the minimum.
    f.record()!.secondsSeeding++;
    await tick();
    expect(f.repo.catalog.getBookRow(book.itemId)).toBeNull();
    expect(f.repo.testRequests.pending()[0]!.phase).toBe("withdrawn");
    f.loseAck();
    await tick();
    expect(f.service.pending()[0]?.phase).toBe("uncertain");
    using db = new Database(f.db.filename);
    const repo = testStores(db);
    await f.sweep("books", { db, repo });
    expect(repo.registrations.review(f.ref).status).toBe("retired");
    expect(f.repo.testRequests.pending()).toEqual([]);
    expect(f.removeCount()).toBe(1);
    expect(await fs.readFile(f.retainedFile, "utf8")).toBe("seed data must survive");
  } finally { await f.close(); }
});

test("withdrawn requests finish after restart without a secondary index for the settled removal", async () => {
  const f = await retirementFixture({ testBook: true, converted: true });
  try {
    const now = Date.now() + 50 * 86400_000;
    f.setNow(now);
    f.record()!.error = 0;
    Object.assign((f.record()!.trackerStats as object[])[0]!, {
      lastAnnounceTime: Math.floor(now / 1000), lastAnnounceSucceeded: true, lastAnnounceResult: "Success",
    });
    await f.sweep("books");
    await f.sweep("books");
    expect(f.repo.testRequests.pending()[0]?.phase).toBe("withdrawn");
    expect(f.repo.registrations.review(f.ref).status).toBe("retired");
    expect(f.db.query(`SELECT key FROM app_state WHERE key GLOB 'torrent-retirement:*'
      AND key NOT GLOB 'torrent-retirement:evidence:*'`).all()).toEqual([]);
    using db = new Database(f.db.filename);
    const repo = testStores(db);
    const removal = db.query<{key:string},[string]>(`SELECT key FROM lifecycle_removals
      WHERE json_extract(value_json,'$.bindingKey')=? AND json_extract(value_json,'$.phase')='retired'`).get(f.binding.key);
    expect(removal).not.toBeNull();
    expect(repo.registrations.bindingOperation(f.binding.key)).toBe(removal!.key);
    const reads = f.readCount();
    await f.sweep("books", { db, repo });
    expect(repo.testRequests.pending()).toEqual([]);
    expect(f.readCount()).toBe(reads);
    expect(f.removeCount()).toBe(1);
  } finally { await f.close(); }
});

test("a second item's binding blocks retirement even after 30 seed days", async () => {
  const f = await retirementFixture({ testBook: true });
  try {
    const { repo } = f;
    const book = repo.testRequests.pending()[0]!;
    const movie = repo.movies.request(book.userId, fixtureMovie, repo.settings.ensureSettings().movies.qualityPolicy);
    const a = queueMovieAcquisition(forMovieAdmission(repo), movie.targetId, "initial").acquisition;
    const transfer = f.db.query<{id:string},[]>("SELECT transfer_id AS id FROM lifecycle_transfer_custody WHERE work_id GLOB 'book:*'").get()!;
    repo.jobs.transaction(() => new InventoryStore(f.db).attach("movie:"+a.id, transfer.id, new Date().toISOString()));
    await review(f);
    expect(repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(f.readCount()).toBe(0);
    expect(f.removeCount()).toBe(0);
  } finally { await f.close(); }
});

test.each(["catalog","shared"])("an independent book claim blocks test retirement even if the test marker remains (%s)", async source => {
  const f = await retirementFixture({ testBook: true, converted:source === "shared" });
  try {
    const book = f.repo.testRequests.pending()[0]!;
    const reader = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "Reader", isAdmin: false });
    if (source === "shared") requestSharedItem(f.db, "ebook:" + book.itemId);
    else f.repo.catalog.recordRequest(book.itemId, reader.id);
    await review(f);
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(f.readCount()).toBe(0);
    expect(f.removeCount()).toBe(0);
  } finally { await f.close(); }
});

test("test cleanup and direct book deletion both preserve a shared publication without a torrent origin", async () => {
  const f = await retirementFixture({ converted:true, testBook:true });
  try {
    const {db,repo} = f;
    const book = repo.testRequests.pending()[0]!;
    new DemandStore(db).request({ id:"independent",userId:null,source:"library",workId:"album:1",family:"album",
      items:[{id:"track:1",format:"track",policyKey:"default"}] }, "now");
    db.transaction(() => {
      db.run("INSERT INTO lifecycle_files VALUES('file','path',5)");
      const versions = new VersionStore(db);
      versions.record({id:"mix:1",acquisitionId:null,createdAt:"now",
        items:["audio:" + book.itemId,"track:1"].map(itemId => ({itemId,files:[{id:"file",sequence:0}]}))});
      versions.publish("track:1","mix:1");
    })();
    await review(f);
    expect(f.readCount()).toBe(0);
    expect(() => repo.catalog.deleteBook(book.itemId)).toThrow("shared with another work");
    expect(repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(db.query("SELECT 1 FROM lifecycle_publications WHERE item_id='track:1' AND status='active'").get()).not.toBeNull();
  } finally { await f.close(); }
});

test.each(["converted","fresh"])("ordinary book adoption during client read cancels test cleanup (%s)", async layout => {
  const f = await retirementFixture({ testBook: true, converted: layout === "converted" });
  try {
    const book = f.repo.testRequests.pending()[0]!;
    f.setReadHook(() => f.repo.catalog.recordRequest(book.itemId,book.userId));
    await review(f);
    expect(f.readCount()).toBeGreaterThan(0);
    expect(f.repo.testRequests.pending()).toEqual([]);
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(f.removeCount()).toBe(0);
  } finally { await f.close(); }
});

for (const kind of ["movie", "tv"] as const) {
  const movieFaults = ["missing origin","missing file","shared seed"];
  const faults = ["independent claim","unknown attachment","missing coverage","live writer",
    ...(kind === "movie" ? movieFaults : [])];
  test.each(["original","converted",...faults])(kind + " test withdraws only after all registrations qualify and retires records without data deletion (%s)", async scenario => {
    const f = await retirementFixture({ converted: scenario !== "original" });
    try {
      const { repo } = f;
      const settings = repo.settings.ensureSettings();
      const media = kind === "movie" ? "movies" : "tv";
      settings[media].managedRoot = path.join(f.root, media);
      settings[media].plexViewPath = "/fixture/" + media;
      repo.settings.updateSettings(settings);
      const user = repo.identity.upsertUser({ provider: "local", providerUserId: "tester", username: "Tester", isAdmin: true });
      const policy = settings.movies.qualityPolicy;
      const request = kind === "movie" ? repo.movies.request(user.id, fixtureMovie, policy)
        : requestFixtureSeasons(repo.tv, user.id, fixtureTvEntry(), policy, [1]);
      const { targetId, requestId } = request;
      if (kind === "tv") repo.retention.request({ namespace: "tv-target", id: String(targetId) }, { expectedRevision: 0, reason: "Test" });
      repo.jobs.transaction(() => repo.testRequests.mark(kind, targetId, requestId, user.id));
      const records = new Map<string, NonNullable<ReturnType<typeof f.record>>>();
      for (const name of ["b", "c"]) {
        const hash = name.repeat(40);
        const a = kind === "movie" ? admittedJob(repo.jobs, queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial"), { status: "succeeded" }).acquisition
          : admittedJob(repo.jobs, storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId, reason: "initial", episodes: repo.tv.wantedEpisodeIds(requestId) }).primary!),
            { status: "succeeded" }).acquisition;
        const torrent = registerVideo(repo[media], a.id, { clientId: f.daemon.clientId, nativeId: hash }, { rootId: media, relativePath: name }, "fixture");
        if (kind === "movie" && name === "b" && (scenario === "converted" || movieFaults.includes(scenario))) {
          const files = [crypto.randomUUID(),crypto.randomUUID()].map(id => ({
            id,relativePath:`files/${id.slice(0,2)}/${id}.mkv`,sizeBytes:11,probe:{},
          }));
          const version = storeVideo(repo.movies, a.id,fixtureFacts(),files);
          publishFixtureMovie(repo.movies, targetId, version, repo.movies.target(targetId)!.revision);
          if (scenario !== "missing origin") sealVideoSource(repo.db, "movie:" + version,torrent);
          const file = "managed:" + files[1]!.id;
          if (scenario === "shared seed")
            f.db.run("INSERT INTO lifecycle_seed_files(transfer_id,file_id) VALUES('torrent:1',?)",[file]);
          if (scenario === "missing file") f.db.run("DELETE FROM lifecycle_version_files WHERE file_id=?",[file]);
          expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
        }
        finishVideo(repo[media], a.id);
        if (name === "c" && scenario === "live writer") {
          const job = repo.jobs.schedule({type:"metadata_hydration"});
          f.db.run("UPDATE operations SET acquisition_id=? WHERE receipt=?",[kind + ":" + a.id,job.id]);
        }
        if (scenario === "missing coverage" && name === "c")
          expect(f.db.run("DELETE FROM lifecycle_acquisition_items WHERE acquisition_id=?",[kind + ":" + a.id]).changes).toBeGreaterThan(0);
        const dir = path.join(settings[media].managedRoot, "downloads", name);
        await fs.mkdir(dir, { recursive: true });
        records.set(hash, { ...f.record()!, hashString: hash, downloadDir: dir, labels: ["Podible " + (kind === "movie" ? "Movies" : "TV")],
          secondsSeeding: name === "b" ? minimum : minimum - 1 });
      }

      f.daemon.read = async binding => ({ ...f.identities, clientId: binding.clientId, record: records.get(binding.hash) ?? null });
      f.daemon.removeRecord = async (binding, snapshot, obligation, beforeSend) => {
        expect(obligation).toBe("minimum");
        beforeSend(daemonRemovalProof(binding,snapshot,f.now())!);
        records.delete(binding.hash);
      };
      const step = () => review(f);
      const version = kind === "movie" ? repo.movies.target(targetId)!.active_version_id : null;
      const protectedState = () => {
        expect(records.size).toBe(2);
        expect(repo.testRequests.get(kind,targetId)?.phase).toBe(version ? "released" : "testing");
        const request = repo[media].requestById(requestId)!;
        if (version) {
          expect(request.withdrawn_at).toBeTruthy();
          expect(repo.movies.target(targetId)!.active_version_id).toBe(version);
        } else expect(request.withdrawn_at).toBeNull();
      };
      await step();
      protectedState();
      records.get("c".repeat(40))!.secondsSeeding = minimum;
      if (scenario !== "original" && scenario !== "converted") {
        const member = f.db.query<{item_id:string},[string]>("SELECT item_id FROM lifecycle_request_items WHERE id=?").get(kind + ":" + requestId)!;
        if (scenario === "independent claim") requestSharedItem(f.db, member.item_id);
        else if (scenario === "unknown attachment") {
          f.db.run("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,finished_at) VALUES('other','initial','finished','before','after')");
          f.db.run("INSERT INTO lifecycle_acquisition_transfers SELECT 'other',id FROM lifecycle_transfers WHERE native_id=?",["c".repeat(40)]);
        }
        await step();
        protectedState();
        return;
      }
      await step();
      expect(repo[media].requestById(requestId)?.withdrawn_at).toBeTruthy();
      expect(repo.testRequests.get(kind,targetId)?.phase).toBe("withdrawn");
      // Withdrawal has no missing selected link to restore. The retirement
      // sweep must settle both records without another Plex scan.
      await reconcileWithdrawal(repo, media, f.daemon.clientId, false);
      await step();
      await step();
      await step();
      expect(records.size).toBe(0);
      expect(repo.testRequests.pending()).toEqual([]);
    } finally { await f.close(); }
  });
}
