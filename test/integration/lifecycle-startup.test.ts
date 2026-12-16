import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { finalizeJobJournalMigration, openDatabase } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { revision, usesLifecycle } from "../../src/db/lifecycle/installation";
import { BooksRepo } from "../../src/repo";
import { triggerAutoAcquire } from "../../src/library/service";
import { previousPublications } from "../fixtures/previous-publications";

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "podible-first-boot-"));
  return {
    file: join(root, "app.sqlite"),
    [Symbol.dispose]() { rmSync(root, { recursive: true, force: true }); },
  };
}

function schema(db: Database) {
  return db.query<{ name: string; type: string; sql: string }, []>(`
    SELECT name,type,sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY type,name`)
    .all().map(row => ({ ...row, sql: row.sql.replace(/[ \t]+$/gm, "") }));
}

test("first boot and offline conversion install identical application objects and job constraints", () => {
  using f = fixture();
  using converted = new Database(":memory:");
  runMigrations(converted);
  finalizeJobJournalMigration(converted);
  convertApplication(converted);
  using fresh = openDatabase(f.file);
  expect(usesLifecycle(fresh)).toBe(true);
  expect(fresh.query("SELECT name FROM sqlite_schema WHERE name IN ('movie_versions','tv_versions','media_torrents')").all()).toEqual([]);
  expect(schema(fresh)).toEqual(schema(converted));
  const migrations = (db: Database) => db.query("SELECT id FROM schema_migrations ORDER BY id").values();
  expect(migrations(fresh)).toEqual(migrations(converted));
  expect(fresh.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
  expect(fresh.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
  expect(fresh.query("PRAGMA foreign_key_check").values()).toEqual([]);
  const repo = new BooksRepo(fresh);
  const job = repo.createJob({ type:"metadata_hydration" });
  expect(() => fresh.run("UPDATE jobs SET acquisition_id='missing' WHERE id=?", [job.id])).toThrow(/FOREIGN KEY/);
  using worker = openDatabase(f.file);
  expect(new BooksRepo(worker).getJob(job.id)).toEqual(job);
  expect(usesLifecycle(worker)).toBe(true);
});

test("revision 24 never discards a physical torrent table and rolls back interrupted view removal", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  db.exec(`CREATE TABLE media_torrents(id INTEGER);
    INSERT INTO media_torrents VALUES(42);
    UPDATE lifecycle_installation SET revision=24`);
  expect(() => openDatabase(f.file)).toThrow(/media_torrents/);
  expect(db.query("SELECT id FROM media_torrents").values()).toEqual([[42]]);
  db.exec(`ALTER TABLE media_torrents RENAME TO preserved;
    CREATE VIEW media_torrents AS SELECT id FROM preserved;
    CREATE TRIGGER interrupt BEFORE UPDATE ON lifecycle_installation BEGIN SELECT RAISE(ABORT,'interrupted'); END`);
  expect(() => openDatabase(f.file)).toThrow("interrupted");
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[24]]);
  expect(db.query("SELECT id FROM media_torrents").values()).toEqual([[42]]);
  db.exec("DROP TRIGGER interrupt");
  using worker = openDatabase(f.file);
  expect(worker.query("SELECT id FROM preserved").values()).toEqual([[42]]);
  expect(worker.query("SELECT name FROM sqlite_schema WHERE name='media_torrents'").all()).toEqual([]);
  expect(usesLifecycle(worker)).toBe(true);
});

test("revision 19 recovers explicit download requirements but not guesses, even after interrupted DDL", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const repo = new BooksRepo(db);
  const book = repo.catalog.createBook({title:"History",author:"Fixture"});
  const jobs = ["request","unmarked","mixed"].map((authority,index) => {
    const release = repo.bookReleases.create({bookId:book.id,mediaType:"audio",title:"History",provider:"fixture",
      infoHash:String(index).repeat(40),url:"fixture",status:"snatched"});
    const input = {type:"download" as const,bookId:book.id,releaseId:release.id};
    const job = repo.createJob({...input,payload:authority === "unmarked" ? {} : {requiresDemand:true}});
    if (authority === "mixed") repo.createJob(input);
    return job;
  });
  const missing = repo.bookReleases.create({bookId:book.id,mediaType:"audio",title:"Missing",provider:"fixture",
    infoHash:"f".repeat(40),url:"fixture",status:"snatched"});
  const damaged = repo.createJob({type:"download",bookId:book.id,releaseId:missing.id,payload:{requiresDemand:true}});
  db.run("DELETE FROM lifecycle_acquisition_items WHERE acquisition_id=?",["book:"+missing.id]);
  db.exec(`ALTER TABLE lifecycle_transfers DROP COLUMN consumer_manifest;
    ALTER TABLE lifecycle_acquisitions DROP COLUMN authority;
    ALTER TABLE lifecycle_acquisitions DROP COLUMN reservation_manifest;
    UPDATE lifecycle_installation SET revision=19;
    CREATE TRIGGER interrupt BEFORE UPDATE ON lifecycle_installation BEGIN SELECT RAISE(ABORT,'interrupted'); END;`);
  const before = schema(db);
  expect(() => openDatabase(f.file)).toThrow("interrupted");
  expect(schema(db)).toEqual(before);
  db.exec("DROP TRIGGER interrupt");
  using upgraded = openDatabase(f.file);
  const current = new BooksRepo(upgraded);
  expect(() => current.requiresRequest(damaged)).toThrow("Incomplete acquisition authorization");
  expect(jobs.map(job => current.jobAuthority(job))).toEqual(["request","unknown","unknown"]);
  expect(jobs.map(job => current.requiresRequest(job))).toEqual([true,true,true]);
  db.run("UPDATE jobs SET payload_json='{}' WHERE type='download'");
  using restarted = openDatabase(f.file);
  const next = new BooksRepo(restarted);
  expect(jobs.map(job => next.jobAuthority(job))).toEqual(["request","unknown","unknown"]);
  expect(restarted.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(restarted.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
});

test("revision 18 combines history and independent seed obligations atomically across restart", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const latest = schema(db);
  db.exec(`UPDATE lifecycle_installation SET revision=18;
    DROP VIEW lifecycle_seed_consumers;
    DROP VIEW lifecycle_transfer_files;
    DROP TABLE lifecycle_seed_files;
    CREATE TABLE lifecycle_seed_files(
      transfer_id TEXT NOT NULL REFERENCES lifecycle_transfers ON DELETE CASCADE,
      file_id TEXT NOT NULL REFERENCES lifecycle_files ON DELETE CASCADE,
      acquisition_id TEXT,
      FOREIGN KEY(acquisition_id,transfer_id) REFERENCES lifecycle_acquisition_transfers,
      UNIQUE(transfer_id,file_id,acquisition_id)
    ) STRICT;
    CREATE UNIQUE INDEX lifecycle_imported_seeds ON lifecycle_seed_files(transfer_id,file_id) WHERE acquisition_id IS NULL;
    CREATE INDEX lifecycle_seed_consumers_by_file ON lifecycle_seed_files(file_id);
    CREATE VIEW lifecycle_transfer_files AS
      SELECT t.transfer_id,s.file_id FROM lifecycle_version_transfers t
      JOIN lifecycle_file_sources s USING(version_id,acquisition_id)
      UNION SELECT transfer_id,file_id FROM lifecycle_seed_files;
    CREATE VIEW lifecycle_seed_consumers AS SELECT DISTINCT k.id AS file_id,x.transfer_id
      FROM managed_content_file_keys k JOIN lifecycle_seed_files x ON x.file_id=k.inventory_id;
    CREATE TABLE cross_seed_file_history(source_id TEXT NOT NULL,torrent_id INTEGER NOT NULL,
      operation_id TEXT NOT NULL,seeded_at TEXT NOT NULL,PRIMARY KEY(source_id,torrent_id)) WITHOUT ROWID;
    INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('torrent:1','a','aa');
    INSERT INTO torrent_keys(id,location_json,offer_key) VALUES(1,'{}','key');
    INSERT INTO lifecycle_files VALUES('managed:ready','a',10),('other','b',20);
    INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('mirror','reuse','open','then');
    INSERT INTO lifecycle_acquisition_transfers VALUES('mirror','torrent:1');
    INSERT INTO lifecycle_seed_files VALUES('torrent:1','managed:ready',NULL),
      ('torrent:1','managed:ready','mirror'),('torrent:1','other',NULL);
    INSERT INTO cross_seed_file_history VALUES('ready',1,'seed','then'),('late',1,'seed','then'),
      ('gone',99,'removed','before');
    CREATE TRIGGER interrupt BEFORE UPDATE ON lifecycle_installation BEGIN SELECT RAISE(ABORT,'upgrade interrupted'); END;`);
  const old = schema(db);
  expect(() => openDatabase(f.file)).toThrow("upgrade interrupted");
  expect(schema(db)).toEqual(old);
  expect(db.query("SELECT count(*) FROM cross_seed_file_history").values()).toEqual([[3]]);
  expect(db.query("SELECT count(*) FROM lifecycle_seed_files").values()).toEqual([[3]]);
  db.exec("DROP TRIGGER interrupt");
  using upgraded = openDatabase(f.file);
  expect(schema(upgraded)).toEqual(latest);
  expect(upgraded.query("SELECT pending_file FROM lifecycle_seed_files WHERE pending_file IS NOT NULL").values())
    .toEqual([["managed:late"]]);
  expect(upgraded.query("SELECT source_key FROM lifecycle_seed_files WHERE transfer_id IS NULL").values()).toEqual([["gone"]]);
  expect(upgraded.query("SELECT file_id FROM lifecycle_transfer_files ORDER BY file_id").values()).toEqual([["managed:ready"],["other"]]);
  using worker = openDatabase(f.file);
  expect(worker.query("SELECT count(*) FROM lifecycle_seed_files").values()).toEqual([[5]]);
  expect(worker.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
  expect(worker.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("opening revision 14 preserves history without treating surviving links as a complete file manifest", () => {
  using f = fixture();
  const db = openDatabase(f.file);
  db.exec(`ALTER TABLE lifecycle_versions DROP COLUMN coordinator_id;
    ALTER TABLE lifecycle_versions DROP COLUMN file_manifest;
    INSERT INTO lifecycle_versions VALUES('historical',NULL,'earlier');
    UPDATE lifecycle_installation SET revision=14`);
  db.close();
  using upgraded = openDatabase(f.file);
  expect(usesLifecycle(upgraded)).toBe(true);
  expect(upgraded.query("SELECT id,file_manifest FROM lifecycle_versions").get()).toEqual({id:"historical",file_manifest:null});
  expect(upgraded.query("PRAGMA foreign_key_check").values()).toEqual([]);
  expect(upgraded.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
});

function readers(db: Database) {
  const repo = new BooksRepo(db);
  const reader = (username: string) => repo.identity.upsertUser({ provider:"local",providerUserId:username,username });
  const book = repo.catalog.createBook({ title:"Atlas",author:"Writer",addedByUserId:reader("first").id });
  return { repo, id:book.id, second:reader("second").id };
}

test("revision 25 restores only unsettled discovery and rolls back interrupted repair", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const search = triggerAutoAcquire(repo,id,["ebook"]);
  const empty = triggerAutoAcquire(repo,id,["audio"]);
  for (const job of [search,empty]) {
    const run = repo.getJobExecution(job)!.run_id;
    const claim = repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
    if (job === search) repo.operations.checkpoint(claim,{ebook:{adding:{key:"pending"}}});
    repo.operations.advance(claim,() => ({ to:"retry",reason:"fixture",limit:1,at:Date.now() }));
  }
  db.exec(`UPDATE lifecycle_acquisitions SET status='finished',finished_at='old';
    UPDATE lifecycle_installation SET revision=25;
    CREATE TRIGGER interrupt BEFORE UPDATE OF revision ON lifecycle_installation
      BEGIN SELECT RAISE(ABORT,'interrupted'); END;`);
  expect(() => openDatabase(f.file)).toThrow("interrupted");
  expect(db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["finished"],["finished"]]);
  db.exec("DROP TRIGGER interrupt");
  using reopened = openDatabase(f.file);
  const next = new BooksRepo(reopened);
  expect(next.getJobStatus(search)).toBe("failed");
  expect(triggerAutoAcquire(next,id,["ebook"])).toBe(search);
  expect(next.getJobStatus(search)).toBe("queued");
  expect(triggerAutoAcquire(next,id,["audio"])).not.toBe(empty);
  using worker = openDatabase(f.file);
  expect(triggerAutoAcquire(new BooksRepo(worker),id,["ebook"])).toBe(search);
  expect(worker.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
  expect(worker.query("PRAGMA foreign_key_check").values()).toEqual([]);
});

test("another reader joins the active format after restart and only searches for missing formats", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id,second } = readers(db);
  const audio = triggerAutoAcquire(repo,id,["audio"]);
  using worker = openDatabase(f.file);
  const next = new BooksRepo(worker);
  next.catalog.recordRequest(id,second);
  const ebook = triggerAutoAcquire(next,id);
  expect(JSON.parse(next.getJob(ebook)!.payload_json!).media).toEqual(["ebook"]);
  expect(triggerAutoAcquire(repo,id,["audio"])).toBe(audio);
  expect(triggerAutoAcquire(repo,id,["ebook"])).toBe(ebook);
  expect(repo.listJobsByType("acquire")).toHaveLength(2);
  next.markJobCancelled(audio);
  expect(repo.bookReservations(id,["audio"])).toEqual([]);
  repo.retryJob(audio);
  expect(triggerAutoAcquire(next,id,["audio"])).toBe(audio);
  next.markJobCancelled(audio);
  const replacement = triggerAutoAcquire(repo,id,["audio"]);
  expect(replacement).not.toBe(audio);
  expect(() => next.retryJob(audio)).toThrow(/already owns/);
  expect(repo.getJob(audio)?.status).toBe("cancelled");
  expect(repo.catalog.deleteBook(id)).toBe(true);
  expect(worker.query("SELECT id FROM lifecycle_acquisitions").all()).toEqual([]);
  expect(worker.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test.each(["cooldown","retry"])("another reader joins without bypassing an existing %s", reason => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id,second } = readers(db);
  const job = triggerAutoAcquire(repo,id,["audio"]);
  const run = repo.getJobExecution(job)!.run_id;
  const claim = repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  const deadline = Date.now() + 60_000;
  repo.operations.advance(claim,() => reason === "cooldown"
    ? {to:"waiting",stage:"wait-provider",deadline}
    : {to:"retry",reason:"temporary",limit:2,at:deadline});
  const before = repo.operations.get(run);
  repo.catalog.recordRequest(id,second);
  expect(triggerAutoAcquire(repo,id,["audio"])).toBe(job);
  expect(repo.operations.get(run)).toEqual(before);
});

test("ending a discovery and handing its item to a transfer are fenced by the same transaction", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const search = triggerAutoAcquire(repo,id,["ebook"]);
  const job = repo.getJob(search)!;
  repo.assertBookReservation(job);
  expect(() => repo.assertBookReservation({ ...job,payload_json:JSON.stringify({ bookId:id,media:["audio"] }) }))
    .toThrow(/reservation/);
  const run = repo.getJobExecution(search)!.run_id;
  const claim = () => repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  const first = claim();
  repo.operations.advance(first,() => ({ to:"retry",reason:"fixture",limit:1,at:Date.now() }));
  expect(repo.bookReservations(id,["ebook"])).toEqual([]);
  repo.retryJob(search);
  const retry = claim();
  db.exec(`CREATE TRIGGER interrupt BEFORE UPDATE OF status ON lifecycle_acquisitions
    WHEN NEW.status='finished' BEGIN SELECT RAISE(ABORT,'interrupted handoff'); END`);
  expect(() => repo.operations.advance(retry,() => ({to:"done"}))).toThrow(/interrupted handoff/);
  expect(repo.operations.get(run)?.status).toBe("running");
  expect(triggerAutoAcquire(repo,id,["ebook"])).toBe(search);
  db.exec("DROP TRIGGER interrupt");
  const release = repo.bookReleases.create({bookId:id,mediaType:"ebook",title:"Atlas",provider:"fixture",
    infoHash:"a".repeat(40),url:"fixture",status:"snatched"});
  const download = repo.createJob({type:"download",bookId:id,releaseId:release.id});
  repo.operations.advance(retry,() => ({to:"done"}));
  expect(triggerAutoAcquire(repo,id,["ebook"])).toBe(download.id);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("a lost book add prevents duplicate searches before conversion and resumes afterward", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  const { repo,id } = readers(db);
  const search = triggerAutoAcquire(repo,id,["ebook"]);
  const run = repo.getJobExecution(search)!.run_id;
  const claim = repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  repo.operations.checkpoint(claim,{v:1,book:id,ebook:{adding:{key:"pending"}}},"select");
  repo.operations.advance(claim,() => ({to:"retry",reason:"fixture",limit:1,at:Date.now()}));
  expect(repo.bookReservations(id,["ebook"])).toEqual([{job:search,items:["ebook"],specific:false}]);
  expect(() => triggerAutoAcquire(repo,id,["ebook"])).toThrow("Retry job " + search);
  expect(repo.listJobsByType("acquire")).toHaveLength(1);
  const audio = triggerAutoAcquire(repo,id,["audio"]);
  convertApplication(db);
  const next = new BooksRepo(db);
  expect(triggerAutoAcquire(next,id,["ebook"])).toBe(search);
  expect(next.getJobExecution(search)!.run_id).toBe(run);
  expect(triggerAutoAcquire(next,id,["audio"])).toBe(audio);
  expect(next.listJobsByType("acquire")).toHaveLength(2);
});

test("a checkpointed format is not reserved by its waiting sibling, even across conversion and retry", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  const { repo,id } = readers(db);
  const search = triggerAutoAcquire(repo,id);
  const run = repo.getJobExecution(search)!.run_id;
  const claim = repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  const state = {v:1,book:id,audio:"queued"};
  repo.operations.checkpoint(claim,state,"select");
  convertApplication(db);
  const next = new BooksRepo(db);
  expect(next.bookReservations(id,["audio"])).toEqual([]);
  expect(triggerAutoAcquire(next,id,["ebook"])).toBe(search);
  const replacement = triggerAutoAcquire(next,id,["audio"]);
  expect(replacement).not.toBe(search);
  next.operations.advance(claim,() => ({to:"retry",reason:"fixture",limit:1,at:Date.now()}));
  next.retryJob(search);
  expect(triggerAutoAcquire(next,id,["ebook"])).toBe(search);
  const retry = next.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  next.assertBookReservation(next.getJob(search)!);
  next.operations.checkpoint(retry,{...state,ebook:"queued"},"select");
  expect(next.bookReservations(id,["ebook"])).toEqual([]);
  next.markJobCancelled(search);
  expect(() => next.retryJob(search)).toThrow(/already owns/);
  expect(next.getJob(search)?.status).toBe("cancelled");
});

test("transfer retries reserve a failed release and exclude a competing search retry", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const search = triggerAutoAcquire(repo,id,["audio"]);
  repo.markJobCancelled(search);
  const release = repo.bookReleases.create({bookId:id,mediaType:"audio",title:"Atlas",provider:"fixture",
    infoHash:"a".repeat(40),url:"fixture",status:"snatched"});
  const download = repo.createJob({type:"download",bookId:id,releaseId:release.id});
  repo.markJobCancelled(download.id);
  repo.bookReleases.setStatus(release.id,"failed");
  repo.retryJob(download.id);
  expect(triggerAutoAcquire(repo,id,["audio"])).toBe(download.id);
  expect(() => repo.retryJob(search)).toThrow(/already owns/);
  expect(repo.getJob(search)?.status).toBe("cancelled");
  repo.markJobCancelled(download.id);
  repo.retryJob(search);
  expect(() => repo.retryJob(download.id)).toThrow(/already owns/);
  expect(repo.getJob(download.id)?.status).toBe("cancelled");
});

test("neither a limited feed batch nor operator exclusions replace a full search", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const feed = repo.createJob({type:"acquire",bookId:id,payload:{bookId:id,media:["audio"],feedCandidateIds:[11]}});
  const directed = triggerAutoAcquire(repo,id,["ebook"],{rejectedGuids:["excluded"]});
  const full = triggerAutoAcquire(repo,id);
  expect(full).not.toBe(feed.id);
  expect(full).not.toBe(directed);
  expect(JSON.parse(repo.getJob(full)!.payload_json!).media).toEqual(["audio","ebook"]);
  expect(triggerAutoAcquire(repo,id)).toBe(full);
});

test("offline conversion preserves search identity and keeps specific performances separate", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  const { repo,id } = readers(db);
  const specific = repo.createJob({type:"acquire",bookId:id,payload:{bookId:id,media:["audio"],audioEdition:"narrated"}});
  const cancelled = repo.createJob({type:"acquire",bookId:id,payload:{bookId:id,media:["audio","audio"]}}).id;
  repo.markJobCancelled(cancelled);
  const ebook = triggerAutoAcquire(repo,id,["ebook"]);
  convertApplication(db);
  const next = new BooksRepo(db);
  expect(triggerAutoAcquire(next,id,["ebook"])).toBe(ebook);
  expect(next.bookReservations(id,["audio"])).toEqual([{job:specific.id,items:["audio"],specific:true}]);
  const audio = triggerAutoAcquire(next,id,["audio"]);
  expect(audio).not.toBe(specific.id);
  expect(audio).not.toBe(cancelled);
  expect(db.query("SELECT status FROM lifecycle_acquisitions WHERE id=?").values("discovery:" + cancelled)).toEqual([["cancelled"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("revision 23 drops publication views atomically and refuses a table in their place", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  db.exec(`CREATE VIEW tv_active_episodes AS SELECT 1;
    CREATE TABLE tv_targets AS SELECT 17 AS id;
    CREATE VIEW movie_targets AS SELECT 1;
    UPDATE lifecycle_installation SET revision=23`);
  expect(() => openDatabase(f.file)).toThrow(/tv_targets/);
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[23]]);
  expect(db.query("SELECT * FROM tv_targets").values()).toEqual([[17]]);
  expect(db.query("SELECT * FROM tv_active_episodes").values()).toEqual([[1]]);
  db.exec("ALTER TABLE tv_targets RENAME TO preserved; CREATE VIEW tv_targets AS SELECT id FROM preserved");
  using worker = openDatabase(f.file);
  expect(worker.query("SELECT * FROM preserved").values()).toEqual([[17]]);
  expect(worker.query("SELECT name FROM sqlite_schema WHERE name IN ('tv_targets','tv_active_episodes','movie_targets')").all()).toEqual([]);
  expect(worker.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("revision 8 retires acquisition views without replaying discovery", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const job = triggerAutoAcquire(repo,id,["audio"]);
  const names = ["movie_acquisitions","tv_acquisitions","movie_acquisition_downloads","tv_acquisition_downloads"];
  for (const name of names) db.exec(`CREATE VIEW ${name} AS SELECT 1`);
  previousPublications(db);
  db.exec(`DROP INDEX lifecycle_required_request; ALTER TABLE lifecycle_acquisitions DROP COLUMN required_request_id;
    UPDATE lifecycle_installation SET revision=8`);
  using worker = openDatabase(f.file);
  for (const name of names) expect(worker.query("SELECT type FROM sqlite_schema WHERE name=?").get(name)).toBeNull();
  expect(triggerAutoAcquire(new BooksRepo(worker),id,["audio"])).toBe(job);
  expect(worker.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("revision 7 backfills discovery and already retried transfers once without new jobs", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const search = triggerAutoAcquire(repo,id,["ebook"]);
  const release = repo.bookReleases.create({bookId:id,mediaType:"audio",title:"Atlas",provider:"fixture",
    infoHash:"a".repeat(40),url:"fixture",status:"failed"});
  const download = repo.createJob({type:"download",bookId:id,releaseId:release.id});
  previousPublications(db);
  db.exec(`DELETE FROM lifecycle_events WHERE reference LIKE 'discovery:%';
    DELETE FROM lifecycle_acquisition_items WHERE acquisition_id LIKE 'discovery:%';
    DELETE FROM lifecycle_acquisitions WHERE reason='discovery';
    DROP INDEX lifecycle_required_request; ALTER TABLE lifecycle_acquisitions DROP COLUMN required_request_id;
    UPDATE lifecycle_installation SET revision=7;`);
  using upgraded = openDatabase(f.file);
  const next = new BooksRepo(upgraded);
  expect(triggerAutoAcquire(next,id,["ebook"])).toBe(search);
  expect(triggerAutoAcquire(next,id,["audio"])).toBe(download.id);
  using worker = openDatabase(f.file);
  expect(worker.query("SELECT count(*) FROM lifecycle_acquisitions").values()).toEqual([[2]]);
  expect(worker.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("revision 5 upgrades atomically and stale eviction snapshots never override current intent", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  previousPublications(db);
  db.exec(`
    DROP INDEX lifecycle_movie_suspensions;
    DROP TABLE lifecycle_version_releases;
    ALTER TABLE lifecycle_acquisition_items DROP COLUMN reserved;
    DROP VIEW lifecycle_suspensions;
    ALTER TABLE lifecycle_items ADD COLUMN evicted INTEGER NOT NULL DEFAULT 0 CHECK(evicted IN (0,1));
    DROP INDEX lifecycle_required_request; ALTER TABLE lifecycle_acquisitions DROP COLUMN required_request_id;
    UPDATE lifecycle_installation SET revision=5;
    INSERT INTO lifecycle_works VALUES('work','fixture');
    INSERT INTO lifecycle_items VALUES('first','work','track','standard',1),('second','work','track','standard',0);
    INSERT INTO retention_resources VALUES('item','second','evicted','present',1,'now');
    CREATE TRIGGER interrupt BEFORE UPDATE ON lifecycle_installation
      BEGIN SELECT RAISE(ABORT,'upgrade interrupted'); END;
  `);
  const before = schema(db);
  expect(() => openDatabase(f.file)).toThrow("upgrade interrupted");
  expect(schema(db)).toEqual(before);
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[5]]);
  db.exec("DROP TRIGGER interrupt");
  using upgraded = openDatabase(f.file);
  const store = new BooksRepo(upgraded).itemJobs.store;
  expect(store.item("first").evicted).toBe(false);
  expect(store.item("second").evicted).toBe(true);
  using worker = openDatabase(f.file);
  expect(worker.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
  expect(worker.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("startup refuses a pre-cutover database without changing even its journal mode", () => {
  using f = fixture();
  {
    using source = new Database(f.file);
    runMigrations(source);
    new BooksRepo(source);
    source.run("INSERT INTO app_state VALUES ('sentinel','untouched','test')");
    source.exec("PRAGMA journal_mode=DELETE");
  }
  expect(() => openDatabase(f.file)).toThrow("offline lifecycle converter");
  using reopened = new Database(f.file,{readonly:true});
  expect(reopened.query("PRAGMA journal_mode").values()).toEqual([["delete"]]);
  expect(usesLifecycle(reopened)).toBe(false);
  expect(reopened.query("SELECT type FROM sqlite_schema WHERE name='movie_requests'").values()).toEqual([["table"]]);
  expect(reopened.query("SELECT * FROM app_state").values()).toContainEqual(["sentinel","untouched","test"]);
});

for (const [name,sql] of [
  ["missing request store", "CREATE TABLE lifecycle_installation(revision INTEGER)"],
  ["inventory without installation marker", "CREATE TABLE lifecycle_requests(id TEXT)"],
  ["unknown revision", "CREATE TABLE lifecycle_requests(id TEXT); CREATE TABLE lifecycle_installation(revision INTEGER); INSERT INTO lifecycle_installation VALUES(999)"],
] as const) test("startup refuses " + name + " without attempting legacy migrations", () => {
  using f = fixture();
  using source = new Database(f.file);
  source.exec(sql);
  const before = schema(source);
  expect(() => openDatabase(f.file)).toThrow(/lifecycle/);
  expect(schema(source)).toEqual(before);
});
