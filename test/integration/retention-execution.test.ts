import { claimOperation, operationRow } from "../fixtures/operation-row";
import {
  forBookViewEntries, forInspectRetentionCandidate, forMovieAdmission, forQueueMovieEviction,
  forStateWrite,
} from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { expect, spyOn, test } from "bun:test";
import { bookViewEntries } from "../../src/library/book-storage";
import { AttemptStore, InventoryStore, VersionStore } from "@podible/lifecycle/store";
import { setJob } from "../fixtures/jobs";
import { promises as fs } from "node:fs";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { publishSharedVersion, requestSharedItem } from "../fixtures/shared-version";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import type { TestStores } from "../fixtures/stores";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { movieViewEntries } from "../../src/movies/publication";
import { reconcileFixtureView } from "../fixtures/video-state";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { LostLease } from "../../src/runtime/lease";
import { DEFAULT_RETENTION_POLICY } from "@podible/application/settings-schema";
import { retentionPreviewSchema } from "../../src/media/retention-policy-types";
import { inspectRetentionCandidate, previewRetention, queueMovieEviction } from "../../src/media/retention-policy";
import * as eviction from "../../src/media/eviction";
import { OperationStore } from "../../src/db/operations";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { testWorker } from "../fixtures/native-worker";
import { runCleanup } from "../fixtures/maintenance-turn";
import { bindings } from "../../src/worker/bindings/maintenance";
import { RetentionRepo } from "../../src/media/retention-repo";
import { RetentionService } from "../../src/media/retention-service";
import { TvRetentionService } from "../../src/media/tv-retention";
import { pressureSeason } from "../fixtures/pressure-season";
import type { TvRetentionAudit } from "../../src/media/tv-retention-types";

import { clientId, fixture, addEdition } from "../fixtures/pressure";

import { readConsumerCount } from "../../src/media/torrent-retirement-query";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";

function movieEvictions({retention}: TestStores, jobId: number) {
  return retention.removals.forJob(jobId).filter(row => row.namespace === "movie-target")
    .map(row => retention.eviction(row.id)!);
}

test("a finished movie's direct writer still protects the test request and transfer past a terminal receipt", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const {targetId, requestId} = movie.requested;
  const owner = "movie:" + movie.acquisition.id;
  const run = "acquisition:" + owner;
  f.repo.jobs.transaction(() => f.repo.testRequests.mark("movie", targetId, requestId, f.user.id));
  const testRequest = f.repo.testRequests.get("movie", targetId)!;
  // Model a migrated receipt plus a worker still closing out the successful attempt.
  f.db.query(`INSERT INTO operations(id,kind,stage,status,input_json,acquisition_id,created_at,due_ms,updated_ms)
    VALUES('old:movie','movie_acquire','archived','done','null',?,'now',0,0)`).run(owner);
  f.db.query("UPDATE operations SET status='ready',due_ms=0 WHERE id=? AND acquisition_id IS NULL").run(run);
  const lease = claimOperation(f.repo.operations, acquisitionWork.kind, { ...acquisitionWork, id: run })!;
  expect(lease).toBeTruthy();
  const consumers = () => readConsumerCount(f.db, {
    media:"movies", key:"movie", label:"Movie", clientId, hash:movie.hash, directory:path.dirname(movie.seed),
    root:f.settings.movies.managedRoot, rootToken:null, bindingDigest:"movie",
  });
  const receipt = f.repo.jobs.acquisitionReceipt(owner);
  expect(consumers()).toMatchObject({complete:true, jobIds:[receipt]});
  expect(f.repo.jobs.getJobStatus(receipt)).toBe("running");
  f.repo.testRequests.release(testRequest);
  expect(f.repo.testRequests.get("movie", targetId)?.phase).toBe("testing");
  f.repo.operations.advance(lease, () => ({ to:"done" }));
  expect(consumers()).toMatchObject({complete:true, jobIds:[]});
  f.repo.testRequests.release(testRequest);
  expect(f.repo.testRequests.get("movie", targetId)?.phase).toBe("released");
});

test("an edition remains protected between acquisition finish and its direct writer closing", async () => {
  await using f = await fixture();
  const {book,item,version} = await addEdition(f);
  const holding = () => f.repo.retention.holding("books",version,{item,book:book.id});
  expect(holding()).toBeDefined();
  const owner = f.repo.jobs.admit({kind:"book",bookId:book.id,formats:["ebook"],reason:"recovery"}).primary!.acquisition.id;
  const lease = claimOperation(f.repo.operations, acquisitionWork.kind, { ...acquisitionWork, id: "acquisition:"+owner })!;
  expect(lease).toBeTruthy();
  f.repo.jobs.transaction(() => new AttemptStore(f.db).finish(owner,new Date().toISOString()));
  expect(holding()).toBeUndefined();
  f.repo.operations.advance(lease, () => ({ to:"done" }));
  expect(holding()).toBeDefined();
});

test("ambiguous cleanup policies fail before choosing or executing a removal", async () => {
  await using f = await fixture();
  const job = f.repo.jobs.schedule({ type: "retention_cleanup", payload: {} });
  const execute = eviction.executeFileEviction;
  const unexpected = () => { throw Error("Cleanup started"); };
  using ambiguous = spyOn(eviction, "executeFileEviction").mockImplementation((journal, input) => execute(journal, input, { sources: [
    { namespaces: ["first", "shared"], pressure: unexpected, load: unexpected },
    { namespaces: ["shared"], pressure: unexpected, load: unexpected },
  ] }));
  await expect(runCleanup(f.repo, job.id, f.adapters)).rejects.toThrow("Ambiguous eviction policy");
  expect(f.repo.retention.removals.forJob(job.id)).toEqual([]);
});

test("an active audio acquisition protects the same book's ebook from cleanup",async()=>{
  await using f = await fixture();
  const {book,item,file} = await addEdition(f);
  const job = f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
  const observe=f.adapters.observeDisk!;
  let owner:string|undefined;
  f.adapters.observeDisk=async root=>{
    owner ??= f.repo.jobs.admit({kind:"book",bookId:book.id,formats:["audio"]}).primary!.acquisition.id;
    return observe(root);
  };
  await operationDispatcher({...f.context,retentionAdapters:f.adapters})();
  expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  expect(owner).toBeDefined();
  expect(f.repo.operations.get("acquisition:"+owner)?.status).toBe("ready");
  expect(await Bun.file(file).exists()).toBe(true);
  expect(f.repo.retention.journal.selection(item)).not.toBeNull();
  expect(f.repo.catalog.hasActiveBookWork(book.id)).toBe(true);
  expect(f.repo.retention.journal.bookBusy(book.id)).toBe(true);
  const other=f.repo.catalog.createBook({title:"Another book",author:"A writer"});
  expect(f.repo.retention.journal.bookBusy(other.id)).toBe(false);
  expect(f.repo.catalog.hasActiveBookWork(other.id)).toBe(false);
  f.repo.jobs.transaction(()=>{
    f.repo.operations.cancel("acquisition:"+owner);
    new AttemptStore(f.db).finish(owner!,new Date().toISOString(),"cancelled");
  });
  expect(f.repo.retention.journal.bookBusy(book.id)).toBe(false);
  expect(f.repo.catalog.hasActiveBookWork(book.id)).toBe(false);
});

test.each([false,true])("book pressure survives restart with returning demand: %s",async returning=>{
  await using f = await fixture();
  const {book,item,version,file,link} = await addEdition(f);
  const tick = () => operationDispatcher({...f.context,retentionAdapters:f.adapters})();
  const job = f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
  f.adapters.afterCheckpoint = name=>{if(name==="file-staged") throw new Error("interrupted");};
  await expect(tick()).rejects.toThrow("interrupted");
  await f.reopen();
  expect(f.repo.retention.journal.selection(item)).toBeNull();
  expect(bookViewEntries(forBookViewEntries(f.repo),f.settings.libraryRoot)).toHaveLength(0);
  expect(()=>f.repo.catalog.deleteBook(book.id)).toThrow("cleanup");
  if (returning) f.repo.catalog.recordRequest(book.id,f.user.id);
  delete f.adapters.afterCheckpoint;
  f.repo.jobs.retry(job.id);
  await tick();
  expect(f.repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  expect(f.repo.retention.journal.selection(item)?.version).toBe(returning?version:undefined);
  expect(await Bun.file(file).exists()).toBe(returning);
  expect(await Bun.file(link).exists()).toBe(returning);
  expect(f.repo.catalog.claims({id:book.id,addedAt:book.added_at})).toHaveLength(1);
});

test("reconciliation keeps the existing link when the active movie no longer matches its catalog key", async () => {
  await using f = await fixture();
  const first = await f.add(1), other = await f.add(2);
  const entry = movieViewEntries(f.repo.movies,f.roots).find(row => row.contentPath === first.canonical)!;
  const link = path.join(f.roots.viewRoot,entry.relativePath);
  const before = await fs.readlink(link);
  f.db.run("UPDATE movie_version_keys SET movie_id=? WHERE id=?",
    [f.repo.movies.target(other.requested.targetId)!.movie_id,first.versionId]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  await expect(reconcileFixtureView(f.repo.movies,f.roots)).rejects.toThrow("Incomplete publication links");
  expect(await fs.readlink(link)).toBe(before);
});

test("a returning request cannot restore a version that changed movie identity", async () => {
  await using f = await fixture();
  const first = await f.add(1), other = await f.add(2);
  const targetId = first.requested.targetId;
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo),{targetId,expectedRevision:1,reason:"Check restore"},f.adapters);
  f.repo.movies.request(f.user.id,first.movie,defaultVideoQualityPolicy);
  f.db.run("UPDATE movie_version_keys SET movie_id=? WHERE id=?",
    [f.repo.movies.target(other.requested.targetId)!.movie_id,first.versionId]);
  const revision = f.repo.movies.target(targetId)!.revision;
  const {plan} = f.repo.retention.eviction(queued.evictionId)!;
  expect(() => f.repo.jobs.transaction(() => f.repo.retention.removals.finish(plan.id,{
    outcome:"superseded",present:[first.fileId],absent:[],restore:files => f.repo.retention.restoreMovie(plan,files),
  }))).toThrow("Incomplete publication links");
  expect(f.repo.movies.target(targetId)).toMatchObject({revision,active_version_id:null});
  expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
  expect(f.db.query("SELECT 1 FROM lifecycle_publications WHERE item_id=?").get("movie:" + targetId)).toBeNull();
});

test("movie cleanup protects the view while a library rebuild is queued", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Ownership test" }, f.adapters);
  const rebuild = f.repo.jobs.schedule({ type: "movie_reconcile" });
  expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/library/);
  setJob(f.repo.jobs, rebuild.id, { status: "succeeded" });
  f.repo.retention.assertEviction(queued.evictionId);
});

test("movie eviction preserves another publication's link while it awaits activation", async () => {
  await using f = await fixture();
  const evicted = await f.add(1), pending = await f.add(2);
  const link = (target: number) => path.join(f.roots.viewRoot, f.repo.movies.publicationViewRows(target, false)[0]!.relativePath);
  const oldLink = link(evicted.requested.targetId), pendingLink = link(pending.requested.targetId);
  // The publisher has written the link and manifest. The active selection
  // will only become visible after Plex verifies this particular path.
  expect(f.db.run("DELETE FROM lifecycle_publications WHERE item_id=? AND status='active'",
    ["movie:" + pending.requested.targetId]).changes).toBe(1);
  const original = await fs.lstat(pendingLink);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: evicted.requested.targetId, expectedRevision: 1, reason: "Retire one movie",
  }, f.adapters);
  await runCleanup(f.repo, queued.jobId, f.adapters);
  await expect(fs.lstat(oldLink)).rejects.toMatchObject({ code: "ENOENT" });
  await expect(fs.lstat(evicted.canonical)).rejects.toMatchObject({ code: "ENOENT" });
  expect((await fs.lstat(pendingLink)).ino).toBe(original.ino);
  expect(await fs.realpath(pendingLink)).toBe(pending.canonical);
  const manifest = JSON.parse(await fs.readFile(path.join(f.roots.viewRoot, ".podible-view.json"), "utf8"));
  expect(manifest.files[path.relative(f.roots.viewRoot, pendingLink)]).toEqual([pending.relativePath]);
});

test("movie preview checks current claims instead of counting past searches", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const targetId = movie.requested.targetId;
  f.db.exec(`WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5001)
    INSERT INTO movie_attempt_keys(target_id) SELECT ${targetId} FROM n;
    INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,finished_at)
      SELECT 'movie:' || id,'upgrade','finished','2025-01-01','2025-01-02' FROM movie_attempt_keys
      WHERE id > ${movie.acquisition.id};
    INSERT INTO lifecycle_acquisition_items(acquisition_id,item_id)
      SELECT 'movie:' || id,'movie:' || target_id FROM movie_attempt_keys WHERE id > ${movie.acquisition.id}`);
  expect((await inspectRetentionCandidate(forInspectRetentionCandidate(f.repo), targetId, f.adapters)).candidate.eligible).toBe(true);
  new AttemptStore(f.db).start({ id: "independent", reason: "repair",
    createdAt: new Date().toISOString(), itemIds: ["movie:" + targetId] });
  expect((await inspectRetentionCandidate(forInspectRetentionCandidate(f.repo), targetId, f.adapters)).candidate.blockers).toContain("active-acquisitions");
});

for (const conflict of ["retry", "unlinked", "item"] as const) test(`movie cleanup rechecks acquisition ownership: ${conflict}`, async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const targetId = movie.requested.targetId;
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId, expectedRevision: 1, reason: "Ownership test" }, f.adapters);
  f.repo.retention.assertEviction(queued.evictionId);
  const job = f.repo.jobs.acquisitionReceipt("movie:"+movie.acquisition.id);
  if (conflict === "retry") setJob(f.repo.jobs, job, { status: "queued" });
  if (conflict === "unlinked") expect(f.db.run("DELETE FROM operations WHERE receipt=?", [job]).changes).toBe(1);
  if (conflict === "item") new AttemptStore(f.db).start({ id: "independent", reason: "repair",
    createdAt: new Date().toISOString(), itemIds: ["movie:" + targetId] });
  expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/acquisition/);
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

for (const late of [false, true]) test(`movie cleanup protects an unprojected version (late=${late})`, async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  expect((await previewRetention(forInspectRetentionCandidate(f.repo), f.adapters)).candidates[0]?.eligible).toBe(true);
  const queued = late && await queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Shared file test",
  }, f.adapters);
  publishSharedVersion(f.db, movie.fileId);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  if (queued) expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/shared/);
  else expect((await previewRetention(forInspectRetentionCandidate(f.repo), f.adapters)).candidates[0]?.eligible).toBe(false);
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

test("movie eviction without compatibility views rejects an unmapped active version at the deletion fence", async () => {
  await using f = await fixture();
  const movie = await f.add(1), targetId = movie.requested.targetId;
  expect(f.db.query(`SELECT name FROM sqlite_schema
    WHERE name IN ('movie_targets','tv_targets','tv_active_episodes')`).all()).toEqual([]);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId, expectedRevision: 1, reason: "Check selection" }, f.adapters);
  f.repo.retention.assertEviction(queued.evictionId);
  const item = "movie:" + targetId;
  f.db.run("INSERT INTO lifecycle_versions(id,created_at) VALUES('movie:999',datetime('now'))");
  f.db.run("INSERT INTO lifecycle_version_items(version_id,item_id) VALUES('movie:999',?)", [item]);
  f.db.run("INSERT INTO lifecycle_publications(item_id,version_id,status) VALUES(?,'movie:999','active')", [item]);
  let ran = false;
  expect(() => f.repo.retention.withEvictionFence(queued.evictionId, () => { ran = true; })).toThrow(/publication links/i);
  expect(ran).toBe(false);
});

test("a movie claim without a catalog policy key still blocks deletion of the selected version", async () => {
  await using f = await fixture();
  const movie = await f.add(1), targetId = movie.requested.targetId;
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId, expectedRevision: 1, reason: "Check reuse" }, f.adapters);
  f.db.run(`INSERT INTO lifecycle_items(id,work_id,format,policy_key)
    SELECT 'movie:999',work_id,format,'other' FROM lifecycle_items WHERE id=?`, ["movie:" + targetId]);
  const version = "movie:" + movie.versionId;
  f.db.transaction(() => {
    const store = new VersionStore(f.db);
    store.share(version, "movie:" + targetId, "movie:999");
    store.publish("movie:999", version);
  })();
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/selected outside/);
});

test("movie retention fingerprints scoped file metadata during inspection", async () => {
  await using f = await fixture();
  const movie = await f.add(1), other = await f.add(2);
  const inspect = (id: string) => inspectRetentionCandidate(forInspectRetentionCandidate(f.repo), movie.requested.targetId, {
    ...f.adapters, watchHistory: async input => {
      f.db.run("UPDATE managed_content_file_keys SET probe_json='{\"changed\":true}' WHERE id=?", [id]);
      return f.adapters.watchHistory!(input);
    },
  });
  expect((await inspect(other.fileId)).candidate.eligible).toBe(true);
  const changed = await inspect(movie.fileId);
  expect(changed.candidate.eligible).toBe(false);
  expect(changed.detail?.observation.presence).toBe("unknown");
});

for (const missing of ["key", "inventory", "membership"]) test(`movie retention blocks a missing multipart ${missing}`, async () => {
  await using f = await fixture();
  const movie = await f.add(1, 1, 180, 2);
  const inspect = () => inspectRetentionCandidate(forInspectRetentionCandidate(f.repo), movie.requested.targetId, f.adapters);
  expect((await inspect()).candidate.eligible).toBe(true);
  f.db.exec("PRAGMA foreign_keys=OFF");
  if (missing === "key") f.db.run("DELETE FROM managed_content_file_keys WHERE id=?", [movie.fileId]);
  if (missing === "inventory") f.db.run("DELETE FROM lifecycle_files WHERE id=?", ["managed:" + movie.fileId]);
  if (missing === "membership") f.db.run("DELETE FROM lifecycle_version_files WHERE file_id=?", ["managed:" + movie.fileId]);
  const result = await inspect();
  expect(result.candidate.eligible).toBe(false);
  expect(result.detail?.observation.presence).toBe("unknown");
});

test("file collection journals only the detached sweep and rechecks a late seed at the unlink fence", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const file = "managed:" + movie.fileId;
  const decisions = () => f.db.query(`SELECT
    event ->> '$.release' IS NULL, event ->> '$.graph.complete', decision ->> '$.changes[0].kind',
    decision ->> '$.changes[0].resources[0].id',
    (event ->> '$.graph.revision')=(decision ->> '$.changes[0].revision')
    FROM lifecycle_engine_events WHERE event ->> '$.kind'='collect'`).values();
  expect((await previewRetention(forInspectRetentionCandidate(f.repo), f.adapters)).candidates[0]?.eligible).toBe(true);
  expect(decisions()).toEqual([]);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Late registration",
  }, f.adapters);
  expect(decisions()).toEqual([[1,1,"sweep",file,1]]);
  f.repo.retention.assertEviction(queued.evictionId);
  const registration = new TorrentRecordsRepo(f.db).reserve({ clientId, nativeId: "e".repeat(40) },
    { rootId: "movies", relativePath: "late" }, "late");
  f.db.transaction(() => new InventoryStore(f.db).recordSeed("torrent:" + registration.id,registration.id,
    randomUUID(),new Date().toISOString(),[{key:movie.fileId,id:file,mayArriveLater:true}]))();
  let dispatched = false;
  expect(() => f.repo.retention.withEvictionFence(queued.evictionId, () => { dispatched = true; })).toThrow(/shared/);
  expect(dispatched).toBe(false);
  expect(decisions()).toHaveLength(1);
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

for (const damage of ["alias","dangling publication","unlisted membership"] as const)
test(`a file sweep protects a late ${damage} after the original selection is detached`, async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const item = "movie:"+movie.requested.targetId, version = "movie:"+movie.versionId;
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "New ownership evidence",
  }, f.adapters);
  const file = "managed:"+movie.fileId;
  if (damage==="alias") {
    f.db.run("INSERT INTO lifecycle_files SELECT 'foreign',path,size_bytes FROM lifecycle_files WHERE id=?",[file]);
  } else if (damage==="dangling publication") {
    f.db.exec("PRAGMA foreign_keys=OFF");
    f.db.run("INSERT INTO lifecycle_publications(item_id,version_id,status) VALUES('foreign',?,'active')",[version]);
    f.db.exec("PRAGMA foreign_keys=ON");
  } else {
    f.db.transaction(() => new VersionStore(f.db).record({id:"other-version",acquisitionId:null,
      createdAt:new Date().toISOString(),items:[{itemId:item,files:[{id:file,sequence:0}]}]}))();
  }
  let dispatched = false;
  expect(() => f.repo.retention.withEvictionFence(queued.evictionId, () => { dispatched = true; })).toThrow(/shared/);
  expect(dispatched).toBe(false);
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

test("ownership overflow rolls back detachment, scheduling and the sweep journal together", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const item = "movie:"+movie.requested.targetId;
  // Add claims between the hypothetical preview and the committed sweep.
  // Each claim is old enough for pressure policy. The full graph is too big.
  f.db.exec(`CREATE TRIGGER overflow_after_reservation AFTER INSERT ON lifecycle_evictions BEGIN
    INSERT INTO lifecycle_requests(id,source,created_at)
      WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5001)
      SELECT 'bulk:'||i,'library','2000-01-01T00:00:00.000Z' FROM n;
    INSERT INTO lifecycle_request_items(id,item_id)
      SELECT id,'movie:'||NEW.resource_id FROM lifecycle_requests WHERE id GLOB 'bulk:*';
  END`);
  const operations = () => f.db.query("SELECT id FROM operations ORDER BY id").values();
  const before = operations();
  await expect(queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId:movie.requested.targetId,expectedRevision:1,reason:"Bounded snapshot",
  },f.adapters)).rejects.toThrow(/ownership changed/);
  expect(operations()).toEqual(before);
  expect(f.repo.retention.journal.selection(item)?.version).toBe("movie:"+movie.versionId);
  expect(f.db.query("SELECT id FROM lifecycle_evictions").values()).toEqual([]);
  expect(f.db.query("SELECT id FROM lifecycle_engine_events WHERE event ->> '$.kind'='collect'").values()).toEqual([]);
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

test("retention protects a movie used by an additional seed", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  expect((await previewRetention(forInspectRetentionCandidate(f.repo), f.adapters)).candidates[0]?.eligible).toBe(true);
  const extra = new TorrentRecordsRepo(f.db).reserve({ clientId, nativeId: "f".repeat(40) },
    { rootId: "movies", relativePath: "extra" }, "extra");
  f.db.transaction(() => {
    new InventoryStore(f.db).recordSeed("torrent:" + extra.id,extra.id,randomUUID(),new Date().toISOString(),
      [{key:movie.fileId,id:"managed:" + movie.fileId,mayArriveLater:true}]);
  })();
  expect(f.db.query("SELECT file_id FROM lifecycle_seed_consumers").values()).toEqual([[movie.fileId]]);
  expect((await previewRetention(forInspectRetentionCandidate(f.repo), f.adapters)).candidates[0]?.eligible).toBe(false);
});

test("unrelated file references do not exhaust the budget; a new consumer still blocks removal", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  f.db.exec(`CREATE TABLE extra_consumer(file_id TEXT);
    WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5100)
      INSERT INTO extra_consumer SELECT 'other-' || i FROM n`);
  expect((await previewRetention(forInspectRetentionCandidate(f.repo), f.adapters)).candidates[0]?.eligible).toBe(true);
  f.db.run("INSERT INTO extra_consumer VALUES(?)", [movie.fileId]);
  expect((await previewRetention(forInspectRetentionCandidate(f.repo), f.adapters)).candidates[0]?.eligible).toBe(false);
});

test("retention preview is dry-run and healthy pressure loops do no candidate or provider work", async () => {
  await using f = await fixture();
  const movie = await f.add(1), before = f.db.query("SELECT total_changes() AS n").get();
  const preview = await previewRetention(forInspectRetentionCandidate(f.repo), f.adapters);
  expect(retentionPreviewSchema.parse(preview)).toEqual(preview);
  expect(preview.candidates[0]).toMatchObject({ eligible: true, targetId: movie.requested.targetId });
  expect(preview.candidates[0]!.reclaimableBytes).toBe((await fs.stat(movie.canonical)).blocks * 512);
  expect(preview.candidates[0]!.reclaimableBytes).not.toBe(5000);
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
  f.setAvailable(DEFAULT_RETENTION_POLICY.minimumFreeBytes + 1);
  const job = f.repo.jobs.schedule({ type: "retention_cleanup", payload: {} });
  const calls = f.watchCalls, rpc = f.rpcCalls.length;
  let changes: unknown;
  await runCleanup(f.repo, job.id, f.adapters, undefined, {
    before() { changes = f.db.query("SELECT total_changes() AS n").get(); },
    after() { expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(changes); },
  });
  expect(f.watchCalls).toBe(calls); expect(f.rpcCalls).toHaveLength(rpc);
  expect(movieEvictions(f.repo, job.id)).toEqual([]);
  expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
});

test.each(["movie", "tv"])("shared disk chooses only the less popular %s and leaves the other format alone", async winner => {
  await using f = await fixture();
  const movie = await f.add(1, 2, 120);
  const settings = f.repo.settings.ensureSettings();
  settings.tv.managedRoot = path.join(f.root, "tv");
  settings.tv.plexViewPath = "/fixture/tv";
  settings.tv.plexSectionId = "3";
  f.repo.settings.updateSettings(settings);
  await prepareVideoStorage(forStateWrite(f.repo), path.join(settings.tv.managedRoot, "objects"));
  const scope = pressureSeason(f.repo, f.user, 7);
  const audit = spyOn(TvRetentionService.prototype, "audit").mockResolvedValue({
    season: scope, eligible: true, planReclaimableBytes: 8192, revision: "b".repeat(64),
    membership: { episodeIds: f.repo.tv.activeEpisodes(scope.targetId).map(row => row.episode_id) },
    watch: { episodes: Array.from({ length: 10 }, () => ({ playCount: winner === "tv" ? 1 : 3, lastViewedAt: "2020-01-01" })) },
  } as unknown as TvRetentionAudit);
  const evict = spyOn(TvRetentionService.prototype, "evict").mockResolvedValue({ status: "queued", evictionId: randomUUID(), jobId: 99, blockers: [] });
  try {
    const job = f.repo.jobs.schedule({ type: "retention_cleanup" });
    await runCleanup(f.repo, job.id, f.adapters, { observeDisk: f.adapters.observeDisk });
    expect(audit).toHaveBeenCalledTimes(1);
    expect(evict).toHaveBeenCalledTimes(winner === "tv" ? 1 : 0);
    expect(movieEvictions(f.repo, job.id)).toHaveLength(winner === "movie" ? 1 : 0);
    expect(f.repo.retention.get(movie.key)?.desiredPresence).toBe(winner === "tv" ? "present" : "evicted");
  } finally {
    audit.mockRestore();
    evict.mockRestore();
  }
});

test("pressure leaves test requests to their seed-time retirement policy", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  f.repo.jobs.transaction(() => f.repo.testRequests.mark("movie", movie.requested.targetId, movie.requested.requestId, f.user.id));
  const job = f.repo.jobs.schedule({ type: "retention_cleanup" });
  await runCleanup(f.repo, job.id, f.adapters);
  expect(movieEvictions(f.repo, job.id)).toEqual([]);
  expect(f.repo.retention.get(movie.key)?.desiredPresence).toBe("present");
});

test("eviction intent, selection retirement and outbox roll back together on enqueue failure", async () => {
  await using f = await fixture(); const movie = await f.add(1);
  f.db.exec("CREATE TRIGGER reject_retention_job BEFORE INSERT ON operations WHEN NEW.kind='retention_cleanup' BEGIN SELECT RAISE(ABORT,'fixture outbox unavailable'); END");
  await expect(queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Operator cleanup" }, f.adapters)).rejects.toThrow("outbox unavailable");
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", revision: 1 });
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
  expect(f.db.query("SELECT COUNT(*) AS n FROM lifecycle_evictions").get()).toEqual({ n: 0 });
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
});

test("pressure ranks inspected low-watch/old-watch targets, preserves seeds and measures free space before stopping", async () => {
  await using f = await fixture();
  const popular = await f.add(1, 8, 300), newer = await f.add(2, 1, 90), oldest = await f.add(3, 1, 300);
  f.adapters.afterCheckpoint = async (name) => { if (name === "file-unlinked") f.setAvailable(DEFAULT_RETENTION_POLICY.minimumFreeBytes + 123); };
  const job = f.repo.jobs.schedule({ type: "retention_cleanup", payload: {} });
  await runCleanup(f.repo, job.id, f.adapters);
  const plans = movieEvictions(f.repo, job.id);
  expect(plans).toHaveLength(1); expect(plans[0]!.plan.targetId).toBe(oldest.requested.targetId);
  expect(plans[0]!.result).toMatchObject({ observedAvailableDeltaBytes: DEFAULT_RETENTION_POLICY.minimumFreeBytes + 123, attributedFreedBytes: null });
  await expect(fs.lstat(oldest.canonical)).rejects.toMatchObject({ code: "ENOENT" });
  expect(f.repo.retention.get(oldest.key)).toMatchObject({ desiredPresence: "evicted", actualPresence: "missing" });
  expect(f.repo.movies.target(oldest.requested.targetId)!.active_version_id).toBeNull();
  expect(f.repo.movies.version(oldest.versionId)).not.toBeNull();
  for (const movie of [popular, newer, oldest]) expect((await fs.stat(movie.seed)).size).toBe(5000);
  for (const movie of [popular, newer]) expect((await fs.stat(movie.canonical)).size).toBe(5000);
  expect(f.rpcCalls.every((method) => method === "torrent-get")).toBe(true);
});

test.each(["fresh", "untracked", "unwatched", "unknown-watch", "active-playback", "unknown-playback", "unknown-allocation", "seed-unverified", "hardlink", "active-acquisition"])("%s evidence blocks both preview eligibility and operator deletion", async (kind) => {
  await using f = await fixture(); const movie = await f.add(1);
  const watch = f.watches.get(1)!;
  if (kind === "fresh") f.db.query("UPDATE retention_events SET created_at=? WHERE namespace='movie-target' AND resource_id=?").run(new Date().toISOString(), movie.key.id);
  if (kind === "untracked") { f.db.query("DELETE FROM retention_events WHERE resource_id=?").run(movie.key.id); f.db.query("DELETE FROM retention_resources WHERE resource_id=?").run(movie.key.id); }
  if (kind === "unwatched") { watch.state = "unwatched"; watch.playCount = 0; }
  if (kind === "unknown-watch") watch.coverage = "unknown";
  if (kind === "active-playback") watch.activePlayback = "active";
  if (kind === "unknown-playback") watch.activePlayback = "unknown";
  if (kind === "unknown-allocation") f.adapters.reclaimableAllocation = async () => null;
  if (kind === "seed-unverified") f.torrents.clear();
  if (kind === "hardlink") await fs.link(movie.canonical, path.join(f.root, "foreign-link.mkv"));
  if (kind === "active-acquisition") queueMovieAcquisition(forMovieAdmission(f.repo), movie.requested.targetId, "upgrade");
  const inspected = await inspectRetentionCandidate(forInspectRetentionCandidate(f.repo), movie.requested.targetId, f.adapters);
  expect(inspected.candidate.eligible).toBe(false);
  await expect(queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Operator cleanup" }, f.adapters)).rejects.toThrow("blocked");
  expect((await fs.stat(movie.canonical)).size).toBe(5000);
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
});

test.each(["re-request", "replacement", "sharing", "playback"])("fresh %s after intent retirement fences execution without claiming missing bytes", async (kind) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Operator cleanup" }, f.adapters);
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "evicted", actualPresence: "unknown" });
  f.adapters.afterCheckpoint = async (name) => {
    if (name !== "view-retired") return;
    if (kind === "re-request") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    if (kind === "replacement") { await fs.unlink(movie.canonical); await fs.writeFile(movie.canonical, Buffer.alloc(5000, 99)); }
    if (kind === "sharing") await fs.link(movie.canonical, path.join(f.root, "new-shared-link.mkv"));
    if (kind === "playback") f.watches.get(1)!.activePlayback = "active";
  };
  const run = runCleanup(f.repo, queued.jobId, f.adapters);
  if (kind === "re-request") await expect(run).resolves.toBe("done");
  else await expect(run).rejects.toThrow();
  const plan = f.repo.retention.eviction(queued.evictionId)!;
  if (kind === "re-request") {
    expect(plan.result).toMatchObject({ outcome: "superseded", selectionRestored: true });
    expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
  } else expect(plan.finishedAt).toBeNull();
  expect(f.repo.retention.get(movie.key)!.actualPresence).not.toBe("missing");
  expect((await fs.stat(movie.seed)).size).toBe(5000);
});

test.each(["staging-created", "staging-initialized", "view-retired", "file-staged", "file-unlinked"])("SQLite worker restart recovers eviction after %s without deleting seed storage or replaying intent", async (checkpoint) => {
  await using f = await fixture(); const movie = await f.add(1, 1, 180, 2);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Crash acceptance" }, f.adapters);
  f.db.query("UPDATE operations SET max_attempts=1 WHERE receipt=?").run(queued.jobId);
  let once = true;
  f.adapters.afterCheckpoint = async (name) => {
    expect(f.context.activeLocks?.has("*")).toBe(true);
    if (once && name === checkpoint) { once = false; throw new Error("fixture execution interrupted"); }
  };

  const start = () => testWorker(Object.assign(f.context, { retentionAdapters: f.adapters }));
  let runtime = await start();
  const until = async (status: "failed" | "succeeded") => {
    const deadline = Date.now() + 8000;
    while (f.repo.jobs.getJob(queued.jobId)?.status !== status && Date.now() < deadline) { await runtime.reconcile(); await Bun.sleep(10); }
    expect(f.repo.jobs.getJob(queued.jobId)?.status).toBe(status);
  };
  try {
    await until("failed");
    expect(f.repo.jobs.listActivityJobs().some(job => job.status === "failed")).toBe(true);
    expect(f.repo.retention.get(movie.key)!.actualPresence).not.toBe("missing");
    const runId = operationRow(f.repo.db, queued.jobId)!.id;
    const receipts = f.repo.operations.get(runId)?.state_json;
    expect(receipts).toBeTruthy();
    if (checkpoint.startsWith("staging-")) {
      await expect(fs.lstat(path.join(f.contentRoot, ".podible-retention"))).rejects.toMatchObject({ code: "ENOENT" });
      expect((await fs.readdir(f.contentRoot)).some((name) => name.startsWith(".podible-retention-init-"))).toBe(true);
    }
    await runtime.stop(); await f.reopen();
    f.repo.jobs.retry(queued.jobId); runtime = await start(); await runtime.reconcile();
    await until("succeeded");
    expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).not.toBeNull();
    expect(movieEvictions(f.repo, queued.jobId)).toHaveLength(1);
    expect(f.repo.retention.events(movie.key).filter((event) => event.action === "evicted")).toHaveLength(1);
    expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "evicted", actualPresence: "missing" });
    for (const file of movie.files) await expect(fs.lstat(file.canonical)).rejects.toMatchObject({ code: "ENOENT" });
    expect(f.repo.jobs.getJobStatus(queued.jobId)).toBe("succeeded");
    expect((await fs.stat(movie.seed)).size).toBe(5000);
    expect(f.repo.movies.version(movie.versionId)).not.toBeNull();
  } finally { await runtime.stop(); }
}, 20_000);

test("a stale cleanup cannot outlive newer shared demand across restart", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const targetId = movie.requested.targetId;
  const now = Date.now(), day = 86_400_000;
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId, expectedRevision: 1, reason: "Interrupted cleanup" },
    { ...f.adapters, now: () => now - 45 * day });
  requestSharedItem(f.db, "movie:" + targetId, new Date(now - 40 * day).toISOString());
  await f.reopen();
  expect(() => f.repo.retention.assertEviction(queued.evictionId)).toThrow(/demand/);
  await runCleanup(f.repo, queued.jobId, f.adapters);
  expect(f.repo.retention.eviction(queued.evictionId)!.result).toMatchObject({ outcome: "superseded", selectionRestored: true });
  expect(f.repo.movies.target(targetId)?.active_version_id).toBe(movie.versionId);
  expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
});

test("fresh shared demand protects a movie before cleanup", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  requestSharedItem(f.db, "movie:" + movie.requested.targetId);
  const preview = await inspectRetentionCandidate(forInspectRetentionCandidate(f.repo), movie.requested.targetId, f.adapters);
  expect(preview.candidate.blockers).toContain("fresh-or-unknown-request");
});

for (const source of ["movie request", "shared demand"]) test.each(["file-staged", "file-unlinked"])(`new demand at %s restores proven bytes or preserves honest missing recovery (${source})`, async (checkpoint) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Demand race" }, f.adapters);
  f.adapters.afterCheckpoint = async (name) => {
    if (name !== checkpoint) return;
    if (source === "shared demand") requestSharedItem(f.db, "movie:" + movie.requested.targetId);
    else f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
  };
  await expect(runCleanup(f.repo, queued.jobId, f.adapters)).resolves.toBe("done");
  const restored = checkpoint === "file-staged", result = f.repo.retention.eviction(queued.evictionId)!;
  expect(result.finishedAt).not.toBeNull();
  expect(result.result).toMatchObject({ outcome: "superseded", selectionRestored: restored,
    present: restored ? [movie.fileId] : [], absent: restored ? [] : [movie.fileId] });
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: restored ? "present" : "missing" });
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(restored ? movie.versionId : null);
  expect(f.repo.retention.retiredFileIds(movie.requested.targetId)).toEqual(restored ? [] : [movie.fileId]);
  if (restored) expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
  else await expect(fs.lstat(movie.canonical)).rejects.toMatchObject({ code: "ENOENT" });
  await expect(fs.lstat(path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`))).rejects.toMatchObject({ code: "ENOENT" });
});

test.each(["before-start", "between-proofs"])("new demand %s restores selection without deleting still-canonical members", async (boundary) => {
  await using f = await fixture(); const movie = await f.add(1, 1, 180, 2);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Proof demand race" }, f.adapters);
  if (boundary === "before-start") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
  let requested = false;
  const checkpoint = OperationStore.prototype.checkpoint;
  using proofCheckpoint = spyOn(OperationStore.prototype, "checkpoint").mockImplementation(function (this: OperationStore, ...args) {
    const result = checkpoint.call(this, ...args);
    const row = f.repo.operations.get(args[0].id)!;
    if (boundary === "between-proofs" && !requested && row.state_json && Object.keys(JSON.parse(row.state_json).proofs).length === 1) {
      requested = true;
      f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    }
    return result;
  });
  await expect(runCleanup(f.repo, queued.jobId, f.adapters)).resolves.toBe("done");
  expect(requested).toBe(boundary === "between-proofs");
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: "present" });
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
  expect(f.repo.retention.eviction(queued.evictionId)!.result).toMatchObject({ outcome: "superseded", absent: [] });
  for (const file of movie.files) expect((await fs.stat(file.canonical)).size).toBe(5000);
});

test("cleanup without durable execution cannot commit eviction intent", async () => {
  await using f = await fixture(); const movie = await f.add(1);
  const job = f.repo.jobs.schedule({ type: "retention_cleanup", payload: {} }), before = f.db.query("SELECT total_changes() AS n").get();
  const binding = bindings(f.repo.db, { getSettings: () => f.repo.settings.ensureSettings(), retentionAdapters: f.adapters })
    .find(binding => binding.kind === "retention_cleanup")!;
  expect(() => Reflect.apply(binding.select, undefined, [{ kind: job.type, jobId: job.id }, { job }]))
    .toThrow("Missing worker selection");
  expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
  expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", revision: 1 });
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(movie.versionId);
});

test.each(["file-staged", "file-unlinked", "file-restored", "demand-superseded"])("SQLite restart settles newer demand after %s", async (checkpoint) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Demand restart" }, f.adapters);
  f.db.query("UPDATE operations SET max_attempts=1 WHERE receipt=?").run(queued.jobId);
  let interrupted = false;
  f.adapters.afterCheckpoint = async (name) => {
    if (checkpoint === "file-restored" || checkpoint === "demand-superseded") {
      if (name === "file-staged") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    }
    if (!interrupted && name === checkpoint) { interrupted = true; throw new Error("demand restart interrupted"); }
  };
  const start = () => testWorker(Object.assign(f.context, { retentionAdapters: f.adapters }));
  let runtime = await start();
  const until = async (status: "failed" | "succeeded") => {
    const deadline = Date.now() + 8000;
    while (f.repo.jobs.getJob(queued.jobId)?.status !== status && Date.now() < deadline) { await runtime.reconcile(); await Bun.sleep(10); }
    expect(f.repo.jobs.getJob(queued.jobId)?.status).toBe(status);
  };
  try {
    await until("failed");
    expect(f.repo.jobs.getJob(queued.jobId)!.error).toBe("retention_cleanup-failed");
    await runtime.stop(); await f.reopen();
    f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    f.repo.jobs.retry(queued.jobId); runtime = await start(); await until("succeeded");
    const present = checkpoint !== "file-unlinked";
    expect(f.repo.retention.eviction(queued.evictionId)!.result).toMatchObject({ outcome: "superseded" });
    expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: present ? "present" : "missing" });
    expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBe(present ? movie.versionId : null);
    if (present) {
      expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
      expect((await fs.stat(movie.canonical)).nlink).toBe(1);
      const manifest = JSON.parse(await fs.readFile(path.join(f.roots.viewRoot, ".podible-view.json"), "utf8"));
      expect(JSON.stringify(manifest)).toContain(movie.relativePath);
    }
    await expect(fs.lstat(path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`))).rejects.toMatchObject({ code: "ENOENT" });
  } finally { await runtime.stop(); }
}, 20_000);

test.each(["original", "same-size replacement"])("movie view repair after demand-superseded checks canonical bytes: %s", async kind => {
  await using f = await fixture();
  const movie = await f.add(1);
  const entry = movieViewEntries(f.repo.movies, f.roots).find(row => row.contentPath === movie.canonical)!;
  const link = path.join(f.roots.viewRoot, entry.relativePath);
  const target = await fs.readlink(link);
  const original = await fs.readFile(movie.canonical);
  const { evictionId, jobId } = await queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Interrupted view repair",
  }, f.adapters);
  f.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [jobId]);
  const tick = () => operationDispatcher({ ...f.context, retentionAdapters: f.adapters })();
  const interruption = new Error("Interrupted before movie view repair");
  f.adapters.afterCheckpoint = async name => {
    if (name === "file-staged") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    if (name === "demand-superseded") throw interruption;
  };
  await expect(tick()).rejects.toBe(interruption);
  await f.reopen();
  delete f.adapters.afterCheckpoint;
  expect(f.repo.jobs.getJobStatus(jobId)).toBe("failed");
  expect(f.repo.retention.eviction(evictionId)!.result).toMatchObject({
    outcome: "superseded", selectionRestored: true, present: [movie.fileId],
  });
  await expect(fs.lstat(link)).rejects.toMatchObject({ code: "ENOENT" });
  expect(await fs.readFile(movie.canonical)).toEqual(original);
  const foreign = Buffer.alloc(original.length, 99);
  if (kind === "same-size replacement") {
    await fs.rename(movie.canonical, movie.canonical + ".original");
    await fs.writeFile(movie.canonical, foreign, { flag: "wx" });
  }
  f.repo.jobs.retry(jobId);
  if (kind === "original") {
    expect(await tick()).toBe(true);
    expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(await fs.readlink(link)).toBe(target);
  } else {
    const [retry] = await Promise.allSettled([tick()]);
    const repaired = await fs.readlink(link).catch(error => {
      if (error.code === "ENOENT") return null;
      throw error;
    });
    expect(await fs.readFile(movie.canonical)).toEqual(foreign);
    expect({ retry: retry.status, job: f.repo.jobs.getJobStatus(jobId), link: repaired })
      .toEqual({ retry: "rejected", job: "failed", link: null });
  }
  expect(await fs.readFile(movie.seed)).toEqual(original);
});

test.each(["file-staged", "file-unlinked", "demand-superseded"])("pressure job restart resumes its existing plan after %s", async (checkpoint) => {
  await using f = await fixture(); const movie = await f.add(1);
  const job = f.repo.jobs.schedule({ type: "retention_cleanup", payload: {}, maxAttempts: 1 });
  let interrupted = false;
  f.adapters.afterCheckpoint = async (name) => {
    if (name !== "intent-committed") expect(f.context.activeLocks?.has("*")).toBe(true);
    if (checkpoint === "demand-superseded" && name === "file-staged") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    if (!interrupted && name === checkpoint) { interrupted = true; throw new Error("pressure restart interrupted"); }
  };
  const start = () => testWorker(Object.assign(f.context, { retentionAdapters: f.adapters }));
  let runtime = await start();
  const until = async (status: "failed" | "succeeded") => {
    const deadline = Date.now() + 8000;
    while (f.repo.jobs.getJob(job.id)?.status !== status && Date.now() < deadline) { await runtime.reconcile(); await Bun.sleep(10); }
    expect(f.repo.jobs.getJob(job.id)?.status).toBe(status);
  };
  try {
    await until("failed");
    expect(f.repo.jobs.getJob(job.id)!.error).toBe("retention_cleanup-failed");
    const plan = movieEvictions(f.repo, job.id)[0]!;
    expect(plan).toBeDefined();
    await runtime.stop(); await f.reopen();
    f.repo.jobs.retry(job.id); runtime = await start(); await until("succeeded");
    expect(movieEvictions(f.repo, job.id)).toHaveLength(1);
    expect(f.repo.retention.eviction(plan.id)!.finishedAt).not.toBeNull();
    expect(f.repo.retention.events(movie.key).filter((event) => event.action === "evicted")).toHaveLength(1);
    if (checkpoint === "demand-superseded") {
      expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: "present" });
      expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
      expect(await fs.readFile(path.join(f.roots.viewRoot, ".podible-view.json"), "utf8")).toContain(movie.relativePath);
    } else {
      expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "evicted", actualPresence: "missing" });
      await expect(fs.lstat(movie.canonical)).rejects.toMatchObject({ code: "ENOENT" });
    }
    expect((await fs.stat(movie.seed)).size).toBe(5000);
  } finally { await runtime.stop(); }
}, 20_000);

test("pressure stops on an unknown or changed device and measures once across a lost final observation", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const other = await f.add(2,3);
  const job = f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
  const observe = f.adapters.observeDisk!;
  let staged = false, removed = 0, changed = false, final = false;
  f.adapters.afterCheckpoint = async name => {
    if (name==="file-staged") staged = true;
    if (name==="file-unlinked") removed++;
  };
  f.adapters.observeDisk = async root => {
    expect(root).toBe(f.contentRoot);
    const disk = await observe(root);
    if (removed) return final ? {...disk,availableBytes:4096} : {...disk,device:"wrong"};
    if (!staged || final) return disk;
    return changed ? {...disk,device:"wrong"} : {...disk,state:"unknown",availableBytes:null};
  };
  const tick = () => operationDispatcher({...f.context,retentionAdapters:f.adapters})();
  const retry = async () => {
    await f.reopen();
    expect(f.repo.jobs.getJobStatus(job.id)).toBe("failed");
    f.repo.jobs.retry(job.id);
  };
  await expect(tick()).rejects.toThrow("Cannot measure free space");
  expect(staged).toBe(true);
  expect(removed).toBe(0);
  await retry();
  changed = true;
  await expect(tick()).rejects.toThrow("Cannot measure free space");
  expect(removed).toBe(0);
  await retry();
  changed = false;
  staged = false;
  await expect(tick()).rejects.toThrow("Cannot measure free space");
  expect(removed).toBe(1);
  expect(movieEvictions(f.repo, job.id)[0]?.finishedAt).toBeNull();
  await retry();
  final = true;
  expect(await tick()).toBe(true);
  expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  expect(removed).toBe(1);
  const plans = movieEvictions(f.repo, job.id);
  expect(plans).toHaveLength(1);
  expect(plans[0]!.result).toMatchObject({observedAvailableDeltaBytes:4096,attributedFreedBytes:null});
  expect(await fs.readFile(other.canonical)).toEqual(await fs.readFile(other.seed));
  expect((await fs.stat(movie.seed)).size).toBe(5000);
});

test.each(["canonical", "staged"])("movie eviction rejects a %s file reappearing during final disk observation", async kind => {
  await using f = await fixture();
  const movie = await f.add(1);
  const { evictionId, jobId } = await queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Final absence check",
  }, f.adapters);
  const staged = path.join(f.contentRoot, ".podible-retention", `${evictionId}-${movie.fileId}.mkv`);
  const destination = kind === "canonical" ? movie.canonical : staged;
  const original = await fs.readFile(movie.canonical);
  const foreign = Buffer.alloc(original.length, 99);
  const observe = f.adapters.observeDisk!;
  let unlinked = false, injected = false;
  f.adapters.afterCheckpoint = async name => {
    if (name === "file-unlinked") unlinked = true;
  };
  f.adapters.observeDisk = async directory => {
    const disk = await observe(directory);
    if (unlinked && !injected) {
      await fs.writeFile(destination, foreign, { flag: "wx" });
      injected = true;
    }
    return disk;
  };
  const [cleanup] = await Promise.allSettled([
    runCleanup(f.repo, jobId, f.adapters),
  ]);
  expect(injected).toBe(true);
  expect(await fs.readFile(destination)).toEqual(foreign);
  expect(await fs.readFile(movie.seed)).toEqual(original);
  const eviction = f.repo.retention.eviction(evictionId)!;
  expect({ cleanup: cleanup.status, finished: eviction.finishedAt !== null, result: eviction.result })
    .toEqual({ cleanup: "rejected", finished: false, result: null });
});

test("movie eviction cannot publish staging after lease loss at staging-initialized", async () => {
  await using f = await fixture();
  const movie = await f.add(1);
  const { evictionId, jobId } = await queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Staging lease fence",
  }, f.adapters);
  const runId = operationRow(f.repo.db, jobId)!.id;
  f.adapters.afterCheckpoint = async name => {
    if (name === "staging-initialized") f.repo.operations.cancel(runId);
  };
  await expect(runCleanup(f.repo, jobId, f.adapters))
    .rejects.toBeInstanceOf(LostLease);
  await expect(fs.lstat(path.join(f.contentRoot, ".podible-retention"))).rejects.toMatchObject({ code: "ENOENT" });
  expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
  expect(f.repo.retention.eviction(evictionId)).toMatchObject({ finishedAt: null, result: null });
});

test.each(["bytes", "inode", "hardlink", "proof", "missing-proof", "mount", "seed"])("staged %s corruption is blocked without unlink or false completion", async (kind) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Corruption fence" }, f.adapters);
  f.adapters.afterCheckpoint = async (name) => { if (name === "file-staged") throw new Error("staged fixture interrupted"); };
  await expect(runCleanup(f.repo, queued.jobId, f.adapters)).rejects.toThrow("staged fixture interrupted");
  const staged = path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`);
  if (kind === "bytes") await fs.writeFile(staged, Buffer.alloc(5000, 99));
  if (kind === "inode") { const original = await fs.readFile(staged); await fs.rename(staged, `${staged}.original`); await fs.writeFile(staged, original); }
  if (kind === "hardlink") await fs.link(staged, path.join(f.root, "foreign-link.mkv"));
  const id = operationRow(f.repo.db, queued.jobId)!.id;
  const state = JSON.parse(f.repo.operations.get(id)!.state_json!);
  const proof = `retention:${queued.evictionId}:proof:${movie.fileId}`;
  expect(state.proofs[proof]).toBeDefined();
  if (kind === "proof") state.proofs[proof].sha256 = "0".repeat(64);
  if (kind === "missing-proof") delete state.proofs[proof];
  f.db.run("UPDATE operations SET state_json=?, due_ms=0 WHERE id=?", [JSON.stringify(state), id]);
  if (kind === "mount") await fs.writeFile(path.join(f.contentRoot, ".podible-content.json"), JSON.stringify({ id: randomUUID() }));
  if (kind === "seed") await fs.writeFile(movie.seed, Buffer.alloc(5000, 99));
  delete f.adapters.afterCheckpoint;
  await expect(runCleanup(f.repo, queued.jobId, f.adapters)).rejects.toThrow();
  expect((await fs.stat(staged)).size).toBe(5000);
  expect((await fs.stat(movie.seed)).size).toBe(5000);
  expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
  expect(f.repo.retention.get(movie.key)!.actualPresence).not.toBe("missing");
});

test("supersession never overwrites a new canonical file or restores corrupted staging", async () => {
  for (const kind of ["canonical", "staged"]) {
    await using f = await fixture(); const movie = await f.add(1);
    const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Restore conflict" }, f.adapters);
    const staged = path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`);
    f.adapters.afterCheckpoint = async (name) => {
      if (name !== "file-staged") return;
      await fs.writeFile(kind === "canonical" ? movie.canonical : staged, Buffer.alloc(5000, 99));
      f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    };
    await expect(runCleanup(f.repo, queued.jobId, f.adapters)).rejects.toThrow();
    expect((await fs.readFile(kind === "canonical" ? movie.canonical : staged))[0]).toBe(99);
    expect((await fs.stat(staged)).size).toBe(5000);
    expect(f.repo.retention.get(movie.key)!.desiredPresence).toBe("present");
    expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
  }
});

test.each(["staged replacement", "owner swap", "lost lease"])("movie supersession stops after file-restore-ready: %s", async kind => {
  await using f = await fixture();
  const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: movie.requested.targetId, expectedRevision: 1, reason: "Recovery ownership",
  }, f.adapters);
  const directory = path.join(f.contentRoot, ".podible-retention");
  const staged = path.join(directory, `${queued.evictionId}-${movie.fileId}.mkv`);
  const marker = path.join(directory, ".owner.json");
  const original = await fs.stat(movie.canonical, { bigint: true });
  const bytes = await fs.readFile(movie.canonical);
  const foreign = Buffer.alloc(bytes.length, 99);
  const otherOwner = JSON.stringify({ contentId: randomUUID() });
  let injected = false;
  f.adapters.afterCheckpoint = async name => {
    if (name === "file-staged") f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    if (name !== "file-restore-ready") return;
    if (kind === "staged replacement") {
      // Keep the staged inode while substituting a foreign file.
      await fs.rename(staged, staged + ".original");
      await fs.writeFile(staged, foreign, { flag: "wx" });
    } else if (kind === "owner swap") {
      await fs.writeFile(marker + ".new", otherOwner, { flag: "wx" });
      await fs.rename(marker + ".new", marker);
    } else {
      f.repo.operations.cancel(operationRow(f.repo.db, queued.jobId)!.id);
    }
    injected = true;
  };
  const [cleanup] = await Promise.allSettled([
    runCleanup(f.repo, queued.jobId, f.adapters),
  ]);
  expect(injected).toBe(true);
  const eviction = f.repo.retention.eviction(queued.evictionId)!;
  expect({
    cleanup: cleanup.status, staged: await Bun.file(staged).exists(),
    finished: eviction.finishedAt !== null, result: eviction.result,
  }).toEqual({ cleanup: "rejected", staged: true, finished: false, result: null });
  const linked = kind === "staged replacement" ? staged + ".original" : staged;
  await expect(fs.lstat(movie.canonical)).rejects.toMatchObject({code:"ENOENT"});
  expect(await fs.lstat(linked, { bigint: true })).toMatchObject({ dev: original.dev, ino: original.ino, nlink: 1n });
  expect(await fs.readFile(linked)).toEqual(bytes);
  if (kind === "staged replacement") expect(await fs.readFile(staged)).toEqual(foreign);
  if (kind === "owner swap") expect(await fs.readFile(marker, "utf8")).toBe(otherOwner);
  expect(await fs.readFile(movie.seed)).toEqual(bytes);
  expect(f.repo.movies.target(movie.requested.targetId)!.active_version_id).toBeNull();
});

test.each(["unmarked", "wrong-owner", "symlink"])("foreign %s staging is never adopted or removed", async (kind) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Staging ownership" }, f.adapters);
  const staging = path.join(f.contentRoot, ".podible-retention");
  if (kind === "symlink") await fs.symlink(f.root, staging);
  else {
    await fs.mkdir(staging);
    if (kind === "wrong-owner") await fs.writeFile(path.join(staging, ".owner.json"), JSON.stringify({ contentId: randomUUID() }));
  }
  await expect(runCleanup(f.repo, queued.jobId, f.adapters)).rejects.toThrow();
  expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
  expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
  expect((await fs.lstat(staging)).isSymbolicLink()).toBe(kind === "symlink");
});

// Retiring the exact playback link has its own fence. Only the final
// receipt can race with demand after the bytes have already been unlinked.
test.each([1, 2, 3, 4, 5])("request immediately before filesystem fence %d prevents stale destructive intent", async (boundary) => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Writer fence" }, f.adapters);
  const original = RetentionRepo.prototype.withEvictionFence;
  let calls = 0;
  const fence = spyOn(RetentionRepo.prototype, "withEvictionFence").mockImplementation(function <T>(this: RetentionRepo, id: string, effect: () => T): T {
    if (++calls === boundary) f.repo.movies.request(f.user.id, movie.movie, defaultVideoQualityPolicy);
    return original.call(this, id, effect) as T;
  });
  try {
    await expect(runCleanup(f.repo, queued.jobId, f.adapters)).resolves.toBe("done");
    expect(calls).toBe(boundary);
    if (boundary === 5) {
      await expect(fs.stat(movie.canonical)).rejects.toMatchObject({ code: "ENOENT" });
      expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: "missing" });
    } else {
      expect(await fs.readFile(movie.canonical)).toEqual(await fs.readFile(movie.seed));
      expect(f.repo.retention.get(movie.key)).toMatchObject({ desiredPresence: "present", actualPresence: "present" });
    }
    expect(f.repo.retention.eviction(queued.evictionId)!.result).toMatchObject({ outcome: "superseded" });
  } finally { fence.mockRestore(); }
});

test("playback starting during final seed hashing is re-observed before unlink", async () => {
  await using f = await fixture(); const movie = await f.add(1);
  const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Playback freshness" }, f.adapters);
  let staged = false;
  f.adapters.afterCheckpoint = async (name) => { if (name === "file-staged") staged = true; };
  const original = RetentionService.prototype.seedEvidence;
  const hashing = spyOn(RetentionService.prototype, "seedEvidence").mockImplementation(async function (this: RetentionService, targetId, root, objects) {
    const result = await original.call(this, targetId, root, objects);
    if (staged && objects.some((object) => object.sha256)) f.watches.get(1)!.activePlayback = "active";
    return result;
  });
  try {
    await expect(runCleanup(f.repo, queued.jobId, f.adapters)).rejects.toThrow("Fresh post-hash watch or playback");
    expect((await fs.stat(path.join(f.contentRoot, ".podible-retention", `${queued.evictionId}-${movie.fileId}.mkv`))).size).toBe(5000);
    expect(f.repo.retention.eviction(queued.evictionId)!.finishedAt).toBeNull();
    expect(f.repo.retention.get(movie.key)!.actualPresence).not.toBe("missing");
    expect((await fs.stat(movie.seed)).size).toBe(5000);
  } finally { hashing.mockRestore(); }
});

for (const checkpoint of ["file-staged", "file-unlinked"]) {
  test(`application movie cleanup resumes after ${checkpoint} without touching seed copies`, async () => {
    await using f = await fixture();
    const movie = await f.add(1);
    const files = [{ ...movie, bytes: await fs.readFile(movie.seed) }];
    const queued = await queueMovieEviction(forQueueMovieEviction(f.repo), { targetId: movie.requested.targetId, expectedRevision: 1, reason: "Restart test" }, f.adapters);
    const id = queued.jobId!;
    f.db.query("UPDATE operations SET max_attempts=1 WHERE receipt=?").run(id);
    const tick = (repo: TestStores) => operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings(),
      retentionAdapters: f.adapters })();
    f.adapters.afterCheckpoint = async name => { if (name === checkpoint) throw new Error("interrupted"); };
    await expect(tick(f.repo)).rejects.toThrow("interrupted");
    expect(f.repo.jobs.getJob(id)?.status).toBe("failed");
    await f.reopen();
    const repo = f.repo;
    delete f.adapters.afterCheckpoint;
    repo.jobs.retry(id);
    expect(() => repo.jobs.cancel(id)).toThrow("Maintenance");
    await tick(repo);
    expect(repo.jobs.getJob(id)?.status).toBe("succeeded");
    for (const file of files) {
      expect(await Bun.file(file.canonical).exists()).toBe(false);
      expect(await fs.readFile(file.seed)).toEqual(file.bytes);
    }
  });
}
