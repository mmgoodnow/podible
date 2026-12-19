import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { LifecycleStore, InventoryStore } from "@podible/lifecycle/store";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { recordVideoDecision } from "../../src/db/lifecycle/video-attempts";
import { ContentLossRepo } from "../../src/media/content-loss";
import { ReleaseHealthRepo } from "../../src/media/release-health";
import { readConsumerCount } from "../../src/media/torrent-retirement-query";
import { convertAndStart, offlineDatabase } from "../fixtures/offline-lifecycle";
import { bindTransfer } from "../../src/db/lifecycle/bindings";
import { BookVersions } from "../../src/db/lifecycle/book-versions";
import { fileOrigins, versionDownloads } from "../../src/db/lifecycle/origins";
import { BookAssets } from "../../src/library/book-assets";

function converted(fixture: string) {
  const db = offlineDatabase();
  db.exec(`
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key)
    VALUES(1,'a','aa','{}','key'),(2,'b','bb','{}','other'),(3,'c','cc','{}','reuse');
    ${fixture}
  `);
  convertAndStart(db);
  return db;
}

function links(db: Database) {
  return db.query("SELECT transfer_id,file_id FROM lifecycle_transfer_files ORDER BY 1,2").values();
}

test("recording a seed requires the writer's transaction and no history table", () => {
  using db = converted("");
  expect(db.query("SELECT 1 FROM sqlite_schema WHERE name='cross_seed_file_history'").get()).toBeNull();
  expect(() => new InventoryStore(db)).toThrow("transaction");
});

function movie(extra = "") {
  return converted(`
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,5,'{}','now');
    INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at) VALUES(1,1,'p','{}','now');
    INSERT INTO movie_acquisitions(id,target_id,reason,decision_json,created_at)
      VALUES(4,1,'initial','{"publication":{"acquisitionId":4,"versionId":5,"downloadId":1}}','now');
    INSERT INTO movie_versions(id,movie_id,acquisition_id,facts_json,created_at) VALUES(5,1,4,'{}','now');
    INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at) VALUES('film','path',10,'{}','now');
    INSERT INTO movie_version_files(version_id,file_id,sequence) VALUES(5,'film',0);
    ${extra}
  `);
}

const consumers = (db: Database) => readConsumerCount(db,{
  key: "key", media: "movies", label: "movie", hash: "aa", clientId: "a", directory: "/test",
  root: "/test", rootToken: null, bindingDigest: "digest",
});

test("a new movie records both source links or neither, without a mutable app-state pin", () => {
  using db = movie(`UPDATE movie_acquisitions SET decision_json=NULL;
    INSERT INTO movie_acquisition_downloads VALUES(4,1),(4,2);`);
  const repo = new ReleaseHealthRepo(db);
  db.exec(`CREATE TRIGGER stop_pin BEFORE INSERT ON lifecycle_version_releases BEGIN SELECT RAISE(ABORT,'stop pin'); END`);
  expect(() => repo.bindMovieVersionSource(5,1)).toThrow("stop pin");
  expect(links(db)).toEqual([]);
  db.exec("DROP TRIGGER stop_pin");
  repo.bindMovieVersionSource(5,1);
  repo.bindMovieVersionSource(5,1);
  expect(() => repo.bindMovieVersionSource(5,2)).toThrow("another pinned source");
  expect(links(db)).toEqual([["torrent:1","managed:film"]]);
  expect(db.query("SELECT release_id FROM lifecycle_version_releases").values()).toEqual([["offer:key"]]);
  expect(db.query("SELECT 1 FROM app_state WHERE key LIKE 'release-health:movie-version-source:%'").all()).toEqual([]);
});

test("the movie import pins the selected offer even when the registration started under another key", () => {
  using db = movie(`UPDATE movie_acquisitions SET decision_json=NULL;
    INSERT INTO movie_acquisition_downloads VALUES(4,1);`);
  const repo = new ReleaseHealthRepo(db);
  db.transaction(() => {
    recordVideoDecision(db,"movie",4,JSON.stringify({
      selection:{offerKey:"second"},publication:{versionId:5,acquisitionId:4,downloadId:1,offerKey:"second"},
    }));
    repo.bindMovieVersionSource(5,1,"second");
    recordVideoDecision(db,"movie",4,"{}");
  })();
  expect(repo.versionSources(5)).toMatchObject([{id:1,offerKey:"second"}]);
  expect(fileOrigins(db,["film"])).toMatchObject([{id:1,offer_key:"second"}]);
  expect(db.query("SELECT offer_key FROM lifecycle_transfers WHERE registration_id=1").values()).toEqual([["key"]]);
});

test("late binding uses the exact converted claim, never a mutable movie receipt", () => {
  using db = movie();
  db.run("UPDATE lifecycle_acquisitions SET decision_json=json_set(decision_json,'$.publication.downloadId',2) WHERE id='movie:4'");
  expect(consumers(db).complete).toBe(false);
  expect(links(db)).toEqual([]);
  const bind = db.transaction((id: number) => bindTransfer(db,"movie",4,id));
  bind(2);
  expect(links(db)).toEqual([]);
  expect(fileOrigins(db,["film"])).toEqual([]);
  expect(() => db.transaction(() => {
    bind(1);
    expect(links(db)).toEqual([["torrent:1","managed:film"]]);
    throw new Error("abort");
  })()).toThrow("abort");
  expect(links(db)).toEqual([]);
  bind(1);
  bind(1);
  expect(consumers(db)).toMatchObject({ complete: true, count: 2 });
  expect(links(db)).toEqual([["torrent:1","managed:film"]]);
  expect(versionDownloads(db,"movie:5")?.map(t => t.id)).toEqual([1]);
  expect(fileOrigins(db,["film"])?.map(t => t.id)).toEqual([1]);
  expect(fileOrigins(db,["film"],"movie:2")).toEqual([]);
  expect(fileOrigins(db,["film","unknown"])).toEqual([]);
  expect(() => db.run("DELETE FROM lifecycle_acquisition_transfers WHERE transfer_id='torrent:1'")).toThrow(/FOREIGN KEY/);
  expect(db.query("SELECT count(*) FROM lifecycle_events WHERE event='attached'").values()).toEqual([[2]]);
});

test.each([1,true,"01"])("only an exact, bound numeric movie pin proves provenance (%j)", pin => {
  using db = movie(`
    UPDATE movie_acquisitions SET decision_json=json_set(decision_json,'$.publication.downloadId',2);
    INSERT INTO movie_acquisition_downloads VALUES(4,2);
    INSERT INTO app_state(key,value_json,updated_at) VALUES('release-health:movie-version-source:5',
      '${JSON.stringify({id:pin,clientId:"a",nativeId:"aa",offerKey:"key"})}','now');`);
  expect(consumers(db).complete).toBe(false);
  expect(versionDownloads(db,"movie:5")).toEqual([]);
  db.transaction(() => bindTransfer(db,"movie",4,1))();
  expect(versionDownloads(db,"movie:5")?.map(t => t.id)).toEqual(pin === 1 ? [1] : []);
  expect(fileOrigins(db,["film"])?.map(t => t.id)).toEqual(pin === 1 ? [1] : []);
});

test("truncated publication evidence blocks orphan retirement even if only an alternative was bound", () => {
  using db = movie(`
    UPDATE movie_acquisitions SET decision_json=substr(decision_json,1,length(decision_json)-1);
    INSERT INTO movie_acquisition_downloads VALUES(4,2);`);
  expect(consumers(db).complete).toBe(false);
  expect(versionDownloads(db,"movie:5")).toEqual([]);
  expect(db.query("SELECT version_id FROM lifecycle_origin_holds WHERE client_id IS NULL AND native_id IS NULL")
    .values()).toEqual([["movie:5"]]);
});

test("a lost movie retries only its exact source, not other downloads from the same search", () => {
  using db = movie(`
    UPDATE movie_acquisitions SET finished_at='now';
    INSERT INTO movie_acquisition_downloads VALUES(4,1),(4,2);
    INSERT INTO media_content_losses VALUES('film','movie-target',1,'lost','now');`);
  const losses = new ContentLossRepo(db, () => {}, () => null);
  expect(losses.retryDownloads({namespace:"movie-target",id:"1"})).toEqual([{offer_key:"key",native_id:"aa"}]);
  db.exec("DELETE FROM lifecycle_version_transfers");
  expect(losses.retryDownloads({namespace:"movie-target",id:"1"})).toEqual([]);
});

test.each([
  "DELETE FROM lifecycle_version_releases",
  "DELETE FROM lifecycle_version_files WHERE file_id='managed:tail'",
  "UPDATE lifecycle_transfers SET consumer_manifest=NULL WHERE id='torrent:1'",
])("a surviving file alone cannot authorize publication, reuse or repair: %s", damage => {
  using db = movie(`
    UPDATE movie_acquisitions SET finished_at='now';
    INSERT INTO movie_acquisition_downloads VALUES(4,1),(4,2);
    INSERT INTO media_content_losses VALUES('film','movie-target',1,'lost','now');
    INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at) VALUES('tail','tail',11,'{}','now');
    INSERT INTO movie_version_files(version_id,file_id,sequence) VALUES(5,'tail',1);`);
  const losses = new ContentLossRepo(db, () => {}, () => null);
  function check(count: number) {
    expect(versionDownloads(db,"movie:5")).toHaveLength(count);
    expect(fileOrigins(db,["film"])).toHaveLength(count);
    expect(losses.retryDownloads({namespace:"movie-target",id:"1"})).toHaveLength(count);
  }
  check(1);
  db.exec(damage);
  check(0);
});

test("forgetting imported cross-seed history cannot remove a finished reuse obligation", () => {
  using db = movie(`
    INSERT INTO movie_acquisition_downloads VALUES(4,1);
    UPDATE movie_targets SET active_version_id=5;
    INSERT INTO cross_seed_file_history(source_id,torrent_id,operation_id,seeded_at) VALUES('film',3,'seed','now');`);
  const store = new LifecycleStore(db);
  store.request({ id:"wanted", userId:1, workId:"movie:1",family:"movies",items:[{id:"movie:1",format:"movie",policyKey:"p"}] });
  store.begin({id:"mirror",reason:"reuse",itemIds:["movie:1"]});
  store.attach({acquisitionId:"mirror",release:{id:"mirror",provider:"test",externalId:"copy"},
    transfer:{id:"torrent:3",clientId:"c",nativeId:"cc"}});
  store.reuse("mirror","torrent:3",["managed:film"],4);
  const record = db.query("SELECT operation_id,seeded_at,registration_no FROM lifecycle_seed_files WHERE acquisition_id='mirror'").get();
  expect(record).toEqual({operation_id:"acquisition:mirror",seeded_at:expect.any(String),registration_no:4});
  expect(() => db.transaction(() => new InventoryStore(db).recordSeed("torrent:3",4,"acquisition:mirror",null,
    [{key:"file:managed:film",id:"managed:film",mayArriveLater:false}],"another"))()).toThrow("changed its registration");
  expect(db.query("SELECT count(*) FROM lifecycle_seed_files").values()).toEqual([[2]]);
  db.transaction(() => {
    new InventoryStore(db).retractSeed("torrent:3","seed");
  })();
  expect(db.query("SELECT acquisition_id FROM lifecycle_seed_files").values()).toEqual([["mirror"]]);
  expect(links(db)).toEqual([["torrent:1","managed:film"],["torrent:3","managed:film"]]);
});

test("neither attached alternatives nor mutable catalog receipts replace recorded origins", () => {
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
  // The same transfer is both an original and a seed. Deduplication of
  // inventory must not hide the second obligation from the retention audit.
  expect(db.query("SELECT file_id FROM lifecycle_seed_consumers ORDER BY file_id").values()).toEqual([["movie"],["shared"]]);
  db.transaction(() => {
    new InventoryStore(db).retractSeed("torrent:1","seed");
    expect(links(db)).toEqual([original,tv,reuse]);
    expect(db.query("SELECT file_id FROM lifecycle_seed_consumers").values()).toEqual([["shared"]]);

    db.exec(`INSERT INTO app_state(key,value_json,updated_at)
      VALUES('release-health:movie-version-source:5','{"id":2,"clientId":"b","nativeId":"bb","offerKey":"other"}','now')`);
    const inventory = new InventoryStore(db);
    expect(() => inventory.source("movie:5","movie:4","torrent:2","offer:other")).toThrow("another pinned source");
    expect(() => inventory.source("movie:5","movie:4","torrent:1","offer:other")).toThrow("another pinned source");
    inventory.source("movie:5","movie:4","torrent:1","offer:key");
    bindTransfer(db,"movie",4,3);
    db.exec("UPDATE tv_version_keys SET facts_json='{}' WHERE id=7");
    bindTransfer(db,"tv",6,2);
    expect(links(db)).toEqual([original,tv,reuse]);
    expect(versionDownloads(db,"movie:5")?.map(t => t.id)).toEqual([1]);
    expect(versionDownloads(db,"tv:7")?.map(t => t.id)).toEqual([1]);
    inventory.retractSeed("torrent:3","seed");
    expect(links(db)).toEqual([original,tv]);
  })();
});

function unboundTv(extra = "") {
  return converted(`
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,'show','{}','now');
    INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES(1,1,'p','{}','now');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(10,'a','{}','now');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(1,10);
    INSERT INTO tv_acquisitions(id,target_id,reason,created_at) VALUES(6,1,'initial','now');
    INSERT INTO tv_versions(id,entry_id,target_id,acquisition_id,facts_json,created_at)
      VALUES(7,1,1,6,'{"source":{"ref":{"clientId":"a","nativeId":"aa"}}}','now');
    INSERT INTO managed_content_files VALUES('episode','path',10,'{}','now');
    INSERT INTO tv_version_files VALUES(7,1,'episode',0);
    INSERT INTO tv_version_file_episodes(version_id,file_id,entry_id,episode_id) VALUES(7,'episode',1,10);
    ${extra}
  `);
}

test("a missing historical offer cannot authorize reuse or prevent an otherwise valid attachment", () => {
  using db = unboundTv("UPDATE media_torrents SET offer_key='' WHERE id=1");
  db.transaction(() => bindTransfer(db,"tv",6,1))();
  expect(db.query("SELECT transfer_id FROM lifecycle_acquisition_transfers").values()).toEqual([["torrent:1"]]);
  expect(db.query("SELECT version_id FROM lifecycle_origin_holds WHERE expected_release IS NULL").values()).toEqual([["tv:7"]]);
  expect(links(db)).toEqual([]);
});

test("unbound source references block retirement but cannot be reused until the exact transfer is bound", () => {
  using db = unboundTv();
  const held = () => db.query("SELECT version_id,client_id,native_id FROM lifecycle_origin_holds").values();
  db.exec("UPDATE tv_version_keys SET facts_json='{}' WHERE id=7");
  expect(held()).toEqual([["tv:7","a","aa"]]);
  db.transaction(() => bindTransfer(db,"tv",6,2))();
  expect(held()).toEqual([["tv:7","a","aa"]]);
  expect(versionDownloads(db,"tv:7")).toEqual([]);
  db.transaction(() => bindTransfer(db,"tv",6,1))();
  expect(held()).toEqual([]);
  expect(versionDownloads(db,"tv:7")?.map(t => t.id)).toEqual([1]);
});

test("changing a book component requires exact evidence and removes only stale links", () => {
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
    const assets = new BookAssets(db, () => {}, () => false);
    const edition = assets.getManifestation(1)!;
    const versions = new BookVersions(db);
    versions.editContainer(edition,assets.getAsset(8)!,{remove:["asset:9"]});
    db.exec("UPDATE assets SET source_release_id=1 WHERE id=8");
    expect(links(db)).toEqual([reuse]);
    versions.editContainer(edition,assets.getAsset(8)!,{add:["asset:9"]});
    expect(links(db)).toEqual([source,reuse]);
    new InventoryStore(db).retractSeed("torrent:1","reuse");
    expect(links(db)).toEqual([source,reuse]);
    new InventoryStore(db).retractSeed("torrent:3","reuse");
    expect(links(db)).toEqual([source]);
    new RegistrationJournal(db).claim({clientId:"a",infoHash:"aa"},{
      operationId:crypto.randomUUID(),bindingDigest:"b",configurationDigest:"c",consumerRevision:"1",
    });
    expect(() => new BookAssets(db, () => {}, () => false).addAsset({
      bookId:7,kind:"single",mime:"audio/mpeg",totalSize:10,sourceReleaseId:1,manifestationId:1,
      sequenceInManifestation:2,files:[{path:"part2.mp3",size:10,start:0,end:9,durationMs:100}],
    })).toThrow("retiring or retired");
    expect(links(db)).toEqual([source]);
    expect(db.query("SELECT id FROM asset_file_keys").values()).toEqual([[9]]);
    versions.editContainer(edition,assets.getAsset(8)!,{remove:["asset:9"]});
    db.exec("UPDATE assets SET source_release_id=NULL WHERE id=8");
    versions.editContainer(edition,assets.getAsset(8)!,{add:["asset:9"]});
    expect(links(db)).toEqual([]);
  })();
});
