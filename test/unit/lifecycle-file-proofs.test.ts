import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration, runMigrations } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { refreshProofs } from "../../src/db/lifecycle/file-proofs";
import { bindTransfer } from "../../src/db/lifecycle/bindings";

function converted(fixture: string) {
  const db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  db.exec(`
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key)
    VALUES(1,'a','aa','{}','key'),(2,'b','bb','{}','other'),(3,'c','cc','{}','reuse');
    ${fixture}
  `);
  convertApplication(db);
  return db;
}

function links(db: Database) {
  return db.query("SELECT transfer_id,file_id FROM lifecycle_transfer_files ORDER BY 1,2").values();
}

test("refresh skips legacy databases and requires the converted writer's transaction", () => {
  using legacy = new Database(":memory:");
  refreshProofs(legacy, { torrentId: 1 });
  using db = converted("");
  expect(() => refreshProofs(db, { torrentId: 1 })).toThrow("transaction");
});

test("late binding rechecks a movie receipt without promoting a rejected alternative to a source", () => {
  using db = converted(`
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,5,'{}','now');
    INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at) VALUES(1,1,'p','{}','now');
    INSERT INTO movie_acquisitions(id,target_id,reason,decision_json,created_at)
      VALUES(4,1,'initial','{"publication":{"acquisitionId":4,"versionId":5,"downloadId":1}}','now');
    INSERT INTO movie_versions(id,movie_id,acquisition_id,facts_json,created_at) VALUES(5,1,4,'{}','now');
    INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at) VALUES('film','path',10,'{}','now');
    INSERT INTO movie_version_files(version_id,file_id,sequence) VALUES(5,'film',0);
  `);
  expect(links(db)).toEqual([]);
  const bind = db.transaction((id: number) => bindTransfer(db,"movie",4,id));
  bind(2);
  expect(links(db)).toEqual([]);
  expect(() => db.transaction(() => {
    bind(1);
    expect(links(db)).toEqual([["torrent:1","managed:film"]]);
    throw new Error("abort");
  })()).toThrow("abort");
  expect(links(db)).toEqual([]);
  bind(1);
  bind(1);
  expect(links(db)).toEqual([["torrent:1","managed:film"]]);
  expect(db.query("SELECT count(*) FROM lifecycle_events WHERE event='attached'").values()).toEqual([[2]]);
});

test("video refresh replaces a receipt with a pin, preserving shared TV and reuse evidence", () => {
  using db = converted(`
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,5,'{}','now');
    INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at) VALUES(1,1,'p','{}','now');
    INSERT INTO movie_acquisitions(id,target_id,reason,decision_json,created_at)
    VALUES(4,1,'initial','{"publication":{"acquisitionId":4,"versionId":5,"downloadId":1}}','now');
    INSERT INTO movie_acquisition_downloads(acquisition_id,torrent_id) VALUES(4,1),(4,2);
    INSERT INTO movie_versions(id,movie_id,acquisition_id,facts_json,created_at) VALUES(5,1,4,'{}','now');
    INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at)
    VALUES('shared','path',10,'{}','now'),('movie','other',20,'{}','now');
    INSERT INTO movie_version_files(version_id,file_id,sequence) VALUES(5,'shared',0),(5,'movie',1);
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,'show','{}','now');
    INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES(1,1,'p','{}','now');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(10,'a','{}','now');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(1,10);
    INSERT INTO tv_acquisitions(id,target_id,reason,created_at) VALUES(6,1,'initial','now');
    INSERT INTO tv_acquisition_downloads(acquisition_id,torrent_id) VALUES(6,1);
    INSERT INTO tv_versions(id,entry_id,target_id,acquisition_id,facts_json,created_at)
    VALUES(7,1,1,6,'{"source":{"ref":{"clientId":"a","nativeId":"aa"}}}','now');
    INSERT INTO tv_version_files(version_id,entry_id,file_id,sequence) VALUES(7,1,'shared',0);
    INSERT INTO tv_version_file_episodes(version_id,file_id,entry_id,episode_id) VALUES(7,'shared',1,10);
    INSERT INTO cross_seed_file_history(source_id,torrent_id,operation_id,seeded_at)
    VALUES('shared',3,'seed','now'),('movie',1,'seed','now');
  `);
  const tv = ["torrent:1","managed:shared"];
  const reuse = ["torrent:3","managed:shared"];
  const original = ["torrent:1","managed:movie"];
  expect(links(db)).toEqual([original,tv,reuse]);
  db.transaction(() => {
    db.exec("DELETE FROM cross_seed_file_history WHERE torrent_id=1");
    refreshProofs(db, { torrentId: 1 });
    expect(links(db)).toEqual([original,tv,reuse]);

    db.exec(`INSERT INTO app_state(key,value_json,updated_at)
      VALUES('release-health:movie-version-source:5','{"id":2,"clientId":"b","nativeId":"bb","offerKey":"other"}','now')`);
    refreshProofs(db, { movieVersionId: 5 });
    expect(links(db)).toEqual([tv,["torrent:2","managed:movie"],["torrent:2","managed:shared"],reuse]);

    db.exec("UPDATE app_state SET value_json='{}' WHERE key='release-health:movie-version-source:5'");
    refreshProofs(db, { movieVersionId: 5 });
    expect(links(db)).toEqual([tv,reuse]);

    db.exec("UPDATE tv_version_keys SET facts_json='{}' WHERE id=7");
    refreshProofs(db, { tvVersionId: 7 });
    expect(links(db)).toEqual([reuse]);
    db.exec("DELETE FROM cross_seed_file_history WHERE torrent_id=3");
    refreshProofs(db, { torrentId: 3 });
    expect(links(db)).toEqual([]);
  })();
});

test("asset and torrent refresh require exact book evidence and remove only stale links", () => {
  using db = converted(`
    INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Book','Writer','now','now');
    INSERT INTO releases(id,book_id,provider,title,media_type,info_hash,url,snatched_at,status,updated_at)
    VALUES(1,7,'index','A','audio','AA','url','now','imported','now');
    INSERT INTO book_torrent_bindings(torrent_id,book_id,release_id,created_at) VALUES(1,7,1,'now');
    INSERT INTO manifestations(id,book_id,kind,total_size,created_at,updated_at) VALUES(1,7,'audio',10,'now','now');
    INSERT INTO assets(id,book_id,kind,mime,total_size,manifestation_id,created_at,updated_at)
    VALUES(8,7,'single','audio/mpeg',10,1,'now','now');
    INSERT INTO asset_files(id,asset_id,path,size,start,end,duration_ms,updated_at)
    VALUES(9,8,'audio.mp3',10,0,9,100,'now');
    INSERT INTO cross_seed_file_history(source_id,torrent_id,operation_id,seeded_at)
    VALUES('book-file:9',3,'reuse','now'),('book-file:09',2,'wrong','now');
  `);
  const source = ["torrent:1","asset:9"];
  const reuse = ["torrent:3","asset:9"];
  expect(links(db)).toEqual([reuse]);
  db.transaction(() => {
    db.exec("UPDATE assets SET source_release_id=1 WHERE id=8");
    refreshProofs(db, { assetId: 8 });
    expect(links(db)).toEqual([source,reuse]);
    db.exec("DELETE FROM cross_seed_file_history WHERE torrent_id=3");
    refreshProofs(db, { torrentId: 1 });
    expect(links(db)).toEqual([source,reuse]);
    refreshProofs(db, { torrentId: 3 });
    expect(links(db)).toEqual([source]);
    db.exec("UPDATE assets SET source_release_id=NULL WHERE id=8");
    refreshProofs(db, { assetId: 8 });
    expect(links(db)).toEqual([]);
  })();
});
