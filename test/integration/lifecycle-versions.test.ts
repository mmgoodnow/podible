import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { LifecycleStore } from "@podible/lifecycle/store";
import { openDatabase } from "../../src/db";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { convertLifecycle as convert } from "../fixtures/cutover/convert";
import { convertApplication } from "../fixtures/cutover/application";
import { BooksRepo } from "../../src/repo";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const now = "2026-12-14T00:00:00.000Z";

function fixture() {
  const db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  installPreCutoverSchema(db);
  db.exec(`
    INSERT INTO books(id,title,author,added_at,updated_at) VALUES (1,'Story','Author','${now}','${now}');
    INSERT INTO releases(id,book_id,provider,title,media_type,info_hash,url,snatched_at,status,updated_at)
      VALUES (8,1,'indexer','Story','audio','hash','url','${now}','imported','${now}');
    INSERT INTO manifestations(id,book_id,kind,total_size,preferred_score,created_at,updated_at) VALUES
      (1,1,'audio',60,10,'${now}','${now}'), (2,1,'audio',40,0,'${now}','${now}'),
      (3,1,'ebook',50,0,'${now}','${now}');
    INSERT INTO assets(id,book_id,kind,mime,total_size,manifestation_id,sequence_in_manifestation,
      source_release_id,created_at,updated_at) VALUES
      (1,1,'single','audio/mpeg',30,1,1,8,'${now}','${now}'),
      (2,1,'multi','audio/mpeg',30,1,0,8,'${now}','${now}'),
      (3,1,'single','audio/mpeg',40,2,0,NULL,'${now}','${now}'),
      (4,1,'single','application/pdf',50,3,0,NULL,'${now}','${now}');
    INSERT INTO asset_files(id,asset_id,path,size,start,end,duration_ms,updated_at) VALUES
      (1,1,'third.mp3',30,0,29,1,'${now}'), (2,2,'second.mp3',20,10,29,1,'${now}'),
      (3,2,'first.mp3',10,0,9,1,'${now}'), (4,3,'other.mp3',40,0,39,1,'${now}'),
      (5,4,'story.pdf',50,0,49,0,'${now}');

    INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at) VALUES
      ('1','movie.mkv',100,'{}','${now}'), ('upgrade','upgrade.mkv',200,'{}','${now}'),
      ('pair','pair.mkv',300,'{}','${now}'), ('part','part.mkv',400,'{}','${now}'),
      ('old','old.mkv',500,'{}','${now}');
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES (1,100,'{}','${now}');
    INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at) VALUES
      (4,1,'default','{}','${now}'), (5,1,'other','{}','${now}');
    INSERT INTO movie_acquisitions(id,target_id,reason,created_at) VALUES
      (7,4,'initial','${now}'), (8,4,'upgrade','${now}');
    INSERT INTO movie_versions(id,movie_id,acquisition_id,facts_json,created_at) VALUES
      (1,1,7,'{}','${now}'), (2,1,8,'{}','${now}');
    INSERT INTO movie_version_files(version_id,file_id,sequence) VALUES (1,'1',0), (2,'upgrade',0);
    UPDATE movie_targets SET active_version_id=1 WHERE id IN (4,5);
    INSERT INTO movie_publications(target_id,version_id,expected_revision,created_at) VALUES (4,2,0,'${now}');

    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES (1,'show','{}','${now}');
    INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES (4,1,'default','{}','${now}');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES
      (10,'a','{}','${now}'), (11,'b','{}','${now}'), (12,'c','{}','${now}');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES (1,10), (1,11), (1,12);
    INSERT INTO tv_acquisitions(id,target_id,reason,created_at) VALUES
      (7,4,'initial','${now}'), (8,4,'upgrade','${now}');
    INSERT INTO tv_versions(id,entry_id,target_id,acquisition_id,facts_json,created_at) VALUES
      (1,1,4,7,'{}','${now}'), (2,1,4,8,'{}','${now}');
    INSERT INTO tv_version_files(version_id,entry_id,file_id,sequence) VALUES
      (1,1,'old',0), (2,1,'pair',0), (2,1,'part',1);
    INSERT INTO tv_version_file_episodes(version_id,file_id,entry_id,episode_id) VALUES
      (1,'old',1,10), (2,'pair',1,10), (2,'pair',1,11), (2,'part',1,11);
    INSERT INTO tv_active_episodes(target_id,entry_id,episode_id,version_id) VALUES (4,1,10,1);
    INSERT INTO tv_publications(target_id,version_id,expected_revision,created_at) VALUES (4,2,0,'${now}');
  `);
  return db;
}

test("use belongs to the served edition and counts days rather than range requests", () => {
  using db = fixture();
  convert(db);
  let at = "2026-12-14T23:59:00.000Z";
  const store = new LifecycleStore(db,()=>at);
  store.accessed("audio:1","book:1");
  store.accessed("audio:1","book:3");
  at = "2026-12-15T00:00:00.000Z";
  store.accessed("audio:1","book:1");
  store.accessed("audio:1","book:1");
  expect(store.usage("audio:1","book:1")).toEqual({days:2,latest:at});
  expect(store.usage("audio:1","book:2").days).toBe(0);
  expect(store.usage("ebook:1","book:3").days).toBe(0);
  expect(store.history("audio:1").filter(e=>e.event==="accessed")).toHaveLength(2);
});

test("mixed catalog reopens with only one writable request and attempt history", () => {
  using source = fixture();
  source.exec(`
    INSERT INTO users(id,provider,provider_user_id,username,created_at,updated_at)
      VALUES(1,'local','one','one','${now}','${now}');
    INSERT INTO book_requests(id,book_id,user_id,source,created_at) VALUES(1,1,1,'direct','${now}');
    INSERT INTO movie_requests(id,user_id,target_id,created_at,withdrawn_at) VALUES(1,1,4,'${now}','${now}');
    INSERT INTO tv_requests(id,user_id,target_id,request_key,created_at) VALUES(1,1,4,'season','${now}');
    INSERT INTO tv_request_episodes(request_id,entry_id,episode_id) VALUES(1,1,10),(1,1,11);
    UPDATE tv_acquisitions SET request_id=1;
  `);
  const directory = mkdtempSync(join(tmpdir(), "application-test-"));
  try {
    const path = join(directory, "app.sqlite");
    writeFileSync(path, source.serialize());
    {
      using db = new Database(path);
      convertApplication(db);
    }
    using db = openDatabase(path);
    const repo = new BooksRepo(db);
    expect(repo.bookReleases.get(8)?.status).toBe("imported");
    expect(repo.movies.latestAcquisition(4)?.reason).toBe("upgrade");
    expect(repo.tv.acquisitions(4)).toHaveLength(2);
    expect(db.query("SELECT id,count(*) AS items,withdrawn_at FROM lifecycle_demands GROUP BY id ORDER BY id").all())
      .toEqual([{ id: "book:1", items: 2, withdrawn_at: null }, { id: "movie:1", items: 1, withdrawn_at: now },
        { id: "tv:1", items: 2, withdrawn_at: null }]);
    expect(db.query("SELECT count(*) FROM lifecycle_acquisitions").values()).toEqual([[5]]);
    expect(db.query(`SELECT name FROM sqlite_schema WHERE name IN
      ('movie_versions','tv_versions','movie_acquisitions','tv_acquisitions','movie_acquisition_downloads','tv_acquisition_downloads')`).all()).toEqual([]);
    expect(db.query(`SELECT name FROM sqlite_schema WHERE name IN
      ('book_requests','movie_requests','tv_requests','tv_request_episodes','movie_publications','tv_publications',
       'manifestations','book_torrent_bindings','asset_files','managed_content_files','releases')`).all()).toEqual([]);
    expect(db.query(`SELECT name FROM sqlite_schema WHERE name IN
      ('movie_targets','tv_targets','tv_active_episodes','media_torrents')`).all()).toEqual([]);
    const store = new LifecycleStore(db);
    expect(() => repo.movies.selectVersion(4,2,1)).toThrow("changed during publication");
    expect(() => repo.tv.promotePublication(4,2,1)).toThrow("expected revision");
    expect(store.item("movie:4")).toMatchObject({ active: "movie:1", staged: "movie:2" });
    expect(store.item("tv:4:10")).toMatchObject({ active: "tv:1", staged: "tv:2" });
    repo.movies.selectVersion(4,2,0);
    repo.tv.promotePublication(4,2,0);
    // Crash after selecting but before acknowledging. Repeating the selection
    // must not change revisions or touch a second policy on the same movie.
    repo.movies.selectVersion(4,2,0);
    repo.tv.promotePublication(4,2,0);
    repo.movies.clearPublication(4,2);
    repo.tv.clearPublication(4,2);
    expect(db.query("SELECT * FROM lifecycle_publication_intents").all()).toEqual([]);
    expect(repo.movies.target(4)?.revision).toBe(1);
    expect(repo.tv.target(4)?.revision).toBe(1);
    expect(store.item("movie:4")).toMatchObject({ active: "movie:2", staged: null });
    expect(store.item("movie:5")).toMatchObject({ active: "movie:1", staged: null });
    for (const episode of [10,11])
      expect(store.item("tv:4:" + episode)).toMatchObject({ active: "tv:2", staged: null });
    repo.tv.finishAcquisition(8);
    expect(db.query("SELECT status FROM lifecycle_acquisitions WHERE id='tv:8'").values()).toEqual([["finished"]]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("failed application conversion rolls back even the last table rename", () => {
  using db = fixture();
  db.exec("CREATE TABLE tv_attempt_keys(id INTEGER PRIMARY KEY)");
  db.exec("PRAGMA legacy_alter_table=ON");
  expect(() => convertApplication(db)).toThrow(/tv_attempt_keys/);
  expect(db.query("PRAGMA legacy_alter_table").values()).toEqual([[1]]);
  expect(db.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name LIKE 'lifecycle_%'").all()).toEqual([]);
  expect(db.run("UPDATE releases SET status='failed'").changes).toBe(1);
  expect(db.run("UPDATE movie_acquisitions SET finished_at=created_at").changes).toBe(2);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("a converted library keeps the selected edition and seed links", () => {
  using db = fixture();
  db.exec(`
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key)
      VALUES(2,'client','hash','{}','');
    INSERT INTO book_torrent_bindings(torrent_id,book_id,release_id,created_at) VALUES(2,1,8,'${now}');
    INSERT INTO retention_resources VALUES('movie-target','4','evicted','present',1,'${now}');
  `);
  convertApplication(db);
  expect(db.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
  expect(db.query("SELECT count(*) FROM lifecycle_transfer_files WHERE transfer_id='torrent:2'").values()).toEqual([[3]]);
  expect(new BooksRepo(db).assets.editions(1).audio?.manifestation.id).toBe(1);
});

test("imports ordered library versions, policy-specific movie selections and exact TV coverage", () => {
  using db = fixture();
  convert(db);
  const store = new LifecycleStore(db);
  expect(store.item("movie:4")).toMatchObject({ active: "movie:1", staged: "movie:2" });
  expect(store.item("tv:4:10")).toMatchObject({ active: "tv:1", staged: "tv:2" });
  expect(store.item("ebook:1").active).toBe("book:3");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(db.query("SELECT id,path,size_bytes FROM lifecycle_files ORDER BY id").values()).toEqual([
    ["asset:1", "third.mp3", 30], ["asset:2", "second.mp3", 20], ["asset:3", "first.mp3", 10],
    ["asset:4", "other.mp3", 40], ["asset:5", "story.pdf", 50], ["managed:1", "movie.mkv", 100],
    ["managed:old", "old.mkv", 500], ["managed:pair", "pair.mkv", 300], ["managed:part", "part.mkv", 400],
    ["managed:upgrade", "upgrade.mkv", 200],
  ]);
  expect(db.query("SELECT id,acquisition_id,created_at FROM lifecycle_versions ORDER BY id").all()).toEqual([
    { id: "book:1", acquisition_id: "book:8", created_at: now },
    { id: "book:2", acquisition_id: null, created_at: now },
    { id: "book:3", acquisition_id: null, created_at: now },
    { id: "movie:1", acquisition_id: "movie:7", created_at: now },
    { id: "movie:2", acquisition_id: "movie:8", created_at: now },
    { id: "tv:1", acquisition_id: "tv:7", created_at: now },
    { id: "tv:2", acquisition_id: "tv:8", created_at: now },
  ]);
  expect(db.query(`SELECT i.version_id,i.item_id,f.file_id,f.sequence FROM lifecycle_version_items i
    LEFT JOIN lifecycle_version_files f USING(version_id,item_id) ORDER BY i.version_id,i.item_id,f.sequence`).values()).toEqual([
    ["book:1", "audio:1", "asset:3", 0], ["book:1", "audio:1", "asset:2", 1],
    ["book:1", "audio:1", "asset:1", 2], ["book:2", "audio:1", "asset:4", 0],
    ["book:3", "ebook:1", "asset:5", 0],
    ["movie:1", "movie:4", "managed:1", 0], ["movie:1", "movie:5", "managed:1", 0],
    ["movie:2", "movie:4", "managed:upgrade", 0],
    ["tv:1", "tv:4:10", "managed:old", 0], ["tv:2", "tv:4:10", "managed:pair", 0],
    ["tv:2", "tv:4:11", "managed:pair", 0], ["tv:2", "tv:4:11", "managed:part", 1],
  ]);
  expect(db.query("SELECT item_id,version_id,status FROM lifecycle_publications ORDER BY item_id,status").values()).toEqual([
    ["ebook:1", "book:3", "active"],
    ["movie:4", "movie:1", "active"], ["movie:4", "movie:2", "staged"], ["movie:5", "movie:1", "active"],
    ["tv:4:10", "tv:1", "active"], ["tv:4:10", "tv:2", "staged"], ["tv:4:11", "tv:2", "staged"],
  ]);
});

test("rejects unmapped TV files and lets the caller roll back all imports", () => {
  using db = fixture();
  db.exec("DELETE FROM tv_version_file_episodes WHERE file_id='part'");
  expect(() => convert(db)).toThrow(/episode coverage/);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name LIKE 'lifecycle_%'").all()).toEqual([]);
});

test("converted items continue through the same commands after the original tables are gone", () => {
  using db = fixture();
  db.exec(`DELETE FROM tv_publications; DELETE FROM movie_publications;
    UPDATE tv_acquisitions SET finished_at=created_at;
    UPDATE movie_acquisitions SET finished_at=created_at;`);
  convert(db);
  // Keep only shared lifecycle tables and the two job identity columns
  // needed for writer grants. No family tables or payloads can help.
  db.exec("PRAGMA foreign_keys=OFF");
  expect(db.query("SELECT id FROM jobs").all()).toEqual([]);
  const legacy = db.query<{ name: string }, []>(`SELECT name FROM sqlite_schema WHERE type='table'
    AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'lifecycle_%' AND name NOT IN ('retention_resources','app_state')`).all();
  db.exec("DELETE FROM app_state");
  for (const { name } of legacy) db.exec('DROP TABLE "' + name.replaceAll('"', '""') + '"');
  db.exec("CREATE TABLE jobs(id INTEGER PRIMARY KEY, acquisition_id TEXT)");
  db.exec("PRAGMA foreign_keys=ON");
  const store = new LifecycleStore(db);
  for (const [family,workId,format,id,previous] of [
    ["books","book:1","ebook","ebook:1","book:3"],
    ["movies","movie:1","movie","movie:4","movie:1"],
    ["tv","tv:1","tv","tv:4:10","tv:1"],
  ] as const) {
    const acquisitionId = "upgrade:" + id, versionId = "new:" + id;
    store.request({ id: "request:" + id, userId: 42, family, workId, items: [{ id, format, policyKey: "default" }] });
    store.begin({ id: acquisitionId, reason: "upgrade", itemIds: [id] });
    const bound = { acquisitionId, release: { id, provider: "index", externalId: id },
      transfer: { id, clientId: "client", nativeId: id } };
    store.attach(bound);
    store.attach(bound);
    expect(store.history(id).filter(e => e.event === "attached")).toHaveLength(1);
    expect(() => store.attach({ ...bound, transfer: { ...bound.transfer, nativeId: "different" } })).toThrow("identity");
    store.stage({ acquisitionId, transferId: id, releaseId: id, versionId,
      items: [{ itemId: id, files: [{ id, path: "files/" + id, sizeBytes: 10 }] }] });
    const batch = db.query("SELECT scope FROM lifecycle_publication_intents WHERE publisher_id=? AND version_id=?")
      .get(acquisitionId,versionId) as {scope:string};
    const advance = db.query("UPDATE lifecycle_publication_scopes SET revision=? WHERE id=?");
    advance.run(1,batch.scope);
    expect(() => store.activate(versionId,[id])).toThrow("Scope changed");
    expect(store.item(id)).toMatchObject({active:previous,staged:versionId});
    advance.run(0,batch.scope);
    expect(() => store.activate(versionId, ["wrong-item"])).toThrow("coverage");
    expect(store.item(id)).toMatchObject({ active: previous, staged: versionId });
    store.activate(versionId, [id]);
    expect(db.query("SELECT 1 FROM lifecycle_publication_scopes WHERE id=?").get(batch.scope)).toBeNull();
    expect(store.item(id)).toMatchObject({ active: versionId, staged: null });
  }
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("rejects active TV episodes absent from the selected version", () => {
  using db = fixture();
  db.exec("UPDATE tv_active_episodes SET episode_id=12");
  expect(() => convert(db)).toThrow(/Active TV episode/);
});

test("does not pick one release for a book assembled from several acquisitions", () => {
  using db = fixture();
  db.exec(`INSERT INTO releases(id,book_id,provider,title,media_type,info_hash,url,snatched_at,status,updated_at)
    VALUES (9,1,'indexer','Part 2','audio','other','url','${now}','imported','${now}');
    UPDATE assets SET source_release_id=9 WHERE id=1`);
  convert(db);
  expect(db.query("SELECT acquisition_id FROM lifecycle_versions WHERE id='book:1'").get()).toEqual({ acquisition_id: null });
  expect(db.query("SELECT file_id,acquisition_id FROM lifecycle_file_sources WHERE version_id='book:1' ORDER BY file_id").values())
    .toEqual([["asset:1","book:9"],["asset:2","book:8"],["asset:3","book:8"]]);
});

test("keeps empty and pending singleton manifestations unpublished", () => {
  using db = fixture();
  db.exec(`DELETE FROM manifestations WHERE id=2;
    UPDATE manifestations SET preferred_score=-2 WHERE id=1;
    DELETE FROM assets WHERE manifestation_id=3`);
  convert(db);
  expect(db.query("SELECT id FROM lifecycle_versions WHERE id LIKE 'book:%' ORDER BY id").values())
    .toEqual([["book:1"], ["book:3"]]);
  expect(db.query("SELECT item_id FROM lifecycle_publications WHERE version_id LIKE 'book:%'").all()).toEqual([]);
});
