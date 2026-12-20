import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { AttemptStore, LifecycleStore, InventoryStore } from "@podible/lifecycle/store";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { recordVideoDecision } from "../../src/db/lifecycle/video-attempts";
import { ContentLossRepo } from "../../src/media/content-loss";
import { ReleaseHealthRepo } from "../../src/media/release-health";
import { readConsumerCount } from "../../src/media/torrent-retirement-query";
import { openDatabase } from "../../src/db";
import { bookInventory, videoAttempt, videoTarget } from "../fixtures/current-inventory";
import { fixtureFacts } from "../fixtures/movie-services";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { MovieRepo } from "../../src/movies/repo";
import { TvRepo } from "../../src/tv/repo";
import { BookReleases } from "../../src/library/book-releases";
import { TorrentRecordsRepo } from "../../src/media/torrent-records";
import { recordTvVersion } from "../../src/db/lifecycle/video-versions";
import { bindTvSource } from "../../src/db/lifecycle/file-proofs";
import { finishVideoAttempt } from "../../src/db/lifecycle/video-attempts";
import { bindTransfer } from "../../src/db/lifecycle/bindings";
import { BookVersions } from "../../src/db/lifecycle/book-versions";
import { fileOrigins, versionDownloads } from "../../src/db/lifecycle/origins";
import { BookAssets } from "../../src/library/book-assets";
import { damageOrigin } from "../fixtures/origin-damage";

function inventoryDb(key = "key") {
  const db = openDatabase(":memory:");
  const records = new TorrentRecordsRepo(db);
  for (const [clientId,offer] of [["a",key],["b","other"],["c","reuse"]] as const)
    records.reserve({clientId,nativeId:clientId.repeat(2)},{rootId:"movies",relativePath:"film"},offer);
  return db;
}

function seed(db: Database, transfer: number, file: string, operation = "seed") {
  db.transaction(() => new InventoryStore(db).recordSeed("torrent:" + transfer,transfer,operation,"now",
    [{key:file,id:"managed:" + file,mayArriveLater:false}]))();
}

function links(db: Database) {
  return db.query("SELECT transfer_id,file_id FROM lifecycle_transfer_files ORDER BY 1,2").values();
}

test("recording a seed requires the writer's transaction and no history table", () => {
  using db = inventoryDb();
  expect(db.query("SELECT 1 FROM sqlite_schema WHERE name='cross_seed_file_history'").get()).toBeNull();
  expect(() => new InventoryStore(db)).toThrow("transaction");
});

const content = (id:string) => ({id,relativePath:id + ".mkv",sizeBytes:10,probe:{}});

function movie(downloads: number[] = [], files = ["film"]) {
  const db = inventoryDb();
  db.exec("INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,5,'{}','now')");
  videoTarget(db,"movie",1,1,"p");
  videoAttempt(db,"movie",1,4);
  db.transaction(() => {
    for (const id of downloads) bindTransfer(db,"movie",4,id);
  })();
  const movies = new MovieRepo(db, () => {});
  expect(movies.recordVersion(4,fixtureFacts(),files.map(content))).toBe(1);
  return db;
}

function lostMovie(files: string[]) {
  const db = movie([1,2],files);
  new ReleaseHealthRepo(db).bindMovieVersionSource(1,1);
  db.transaction(() => finishVideoAttempt(db,"movie",4,"finished"))();
  db.exec("INSERT INTO media_content_losses VALUES('film','movie-target',1,'lost','now')");
  return db;
}

const consumers = (db: Database) => readConsumerCount(db,{
  key: "key", media: "movies", label: "movie", hash: "aa", clientId: "a", directory: "/test",
  root: "/test", rootToken: null, bindingDigest: "digest",
});

test("a new movie records both source links or neither, without a mutable app-state pin", () => {
  using db = movie([1,2]);
  const repo = new ReleaseHealthRepo(db);
  db.exec(`CREATE TRIGGER stop_pin BEFORE INSERT ON lifecycle_version_origins BEGIN SELECT RAISE(ABORT,'stop pin'); END`);
  expect(() => repo.bindMovieVersionSource(1,1)).toThrow("stop pin");
  expect(links(db)).toEqual([]);
  db.exec("DROP TRIGGER stop_pin");
  repo.bindMovieVersionSource(1,1);
  repo.bindMovieVersionSource(1,1);
  expect(() => repo.bindMovieVersionSource(1,2)).toThrow("another pinned source");
  expect(links(db)).toEqual([["torrent:1","managed:film"]]);
  expect(db.query("SELECT version_id,acquisition_id,transfer_id,release_id,part FROM lifecycle_version_origins").values())
    .toEqual([["movie:1","movie:4","torrent:1","offer:key",0]]);
  expect(db.query("SELECT 1 FROM app_state WHERE key LIKE 'release-health:movie-version-source:%'").all()).toEqual([]);
});

test("the movie import pins the selected offer even when the registration started under another key", () => {
  using db = movie([1]);
  const repo = new ReleaseHealthRepo(db);
  db.transaction(() => {
    recordVideoDecision(db,"movie",4,JSON.stringify({
      selection:{offerKey:"second"},publication:{versionId:1,acquisitionId:4,downloadId:1,offerKey:"second"},
    }));
    repo.bindMovieVersionSource(1,1,"second");
    recordVideoDecision(db,"movie",4,"{}");
  })();
  expect(repo.versionSources(1)).toMatchObject([{id:1,offerKey:"second"}]);
  expect(fileOrigins(db,["film"])).toMatchObject([{id:1,offer_key:"second"}]);
  expect(db.query("SELECT offer_key FROM lifecycle_transfers WHERE registration_id=1").values()).toEqual([["key"]]);
});

test("late binding uses the exact held claim, never a mutable movie receipt", () => {
  using db = movie();
  db.transaction(() => {
    recordVideoDecision(db,"movie",4,JSON.stringify({publication:{acquisitionId:4,versionId:1,downloadId:1}}));
    new InventoryStore(db).holdSource("movie:1",{client:"a",native:"aa",transfer:"torrent:1",release:"offer:key"});
  })();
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
  expect(versionDownloads(db,"movie:1")?.map(t => t.id)).toEqual([1]);
  expect(fileOrigins(db,["film"])?.map(t => t.id)).toEqual([1]);
  expect(fileOrigins(db,["film"],"movie:2")).toEqual([]);
  expect(fileOrigins(db,["film","unknown"])).toEqual([]);
  expect(() => db.run("DELETE FROM lifecycle_acquisition_transfers WHERE transfer_id='torrent:1'")).toThrow(/FOREIGN KEY/);
  expect(db.query("SELECT count(*) FROM lifecycle_events WHERE event='attached'").values()).toEqual([[2]]);
});

test("an unidentified origin blocks orphan retirement even if only an alternative was bound", () => {
  using db = movie([2]);
  db.exec("INSERT INTO lifecycle_origin_holds(version_id) VALUES('movie:1')");
  expect(consumers(db).complete).toBe(false);
  expect(versionDownloads(db,"movie:1")).toEqual([]);
  expect(db.query("SELECT version_id FROM lifecycle_origin_holds WHERE client_id IS NULL AND native_id IS NULL")
    .values()).toEqual([["movie:1"]]);
});

test.each(["missing","torrent:2"])("a lost movie retries only its exact source, not %s", transfer => {
  using db = lostMovie(["film"]);
  const losses = new ContentLossRepo(db, () => {}, () => null);
  expect(losses.retryDownloads({namespace:"movie-target",id:"1"})).toEqual([{offer_key:"key",native_id:"aa"}]);
  damageOrigin(db,"UPDATE lifecycle_version_origins SET transfer_id=?",[transfer]);
  expect(losses.retryDownloads({namespace:"movie-target",id:"1"})).toEqual([]);
});

test.each([
  "DELETE FROM lifecycle_version_origins",
  "UPDATE lifecycle_version_origins SET release_id='missing'",
  "UPDATE lifecycle_version_origins SET release_id='offer:other'",
  "DELETE FROM lifecycle_version_files WHERE file_id='managed:tail'",
  "UPDATE lifecycle_transfers SET consumer_manifest=NULL WHERE id='torrent:1'",
])("a surviving file alone cannot authorize publication, reuse or repair: %s", damage => {
  using db = lostMovie(["film","tail"]);
  const losses = new ContentLossRepo(db, () => {}, () => null);
  function check(count: number) {
    expect(versionDownloads(db,"movie:1")).toHaveLength(count);
    expect(fileOrigins(db,["film"])).toHaveLength(count);
    expect(losses.retryDownloads({namespace:"movie-target",id:"1"})).toHaveLength(count);
  }
  check(1);
  if (damage.startsWith("UPDATE lifecycle_version_origins")) damageOrigin(db,damage);
  else db.exec(damage);
  check(0);
});

test("retracting a seed cannot remove a finished reuse obligation", () => {
  using db = movie([1]);
  new ReleaseHealthRepo(db).bindMovieVersionSource(1,1);
  publishFixtureMovie(new MovieRepo(db, () => {}),1,1,0);
  seed(db,3,"film");
  const store = new LifecycleStore(db);
  store.request({ id:"wanted", userId:1, workId:"movie:1",family:"movies",items:[{id:"movie:1",format:"movie",policyKey:"p"}] });
  new AttemptStore(db).start({id:"mirror",reason:"reuse",itemIds:["movie:1"],createdAt:"then"});
  const mirror = {acquisitionId:"mirror",release:{id:"mirror",provider:"test",externalId:"copy"},
    transfer:{id:"torrent:3",clientId:"c",nativeId:"cc"}};
  store.reserveSource(mirror);
  db.transaction(()=>new InventoryStore(db).assign("mirror",{...mirror.transfer,offerKey:"reuse"},"mirror","then"))();
  expect(()=>store.attach({...mirror,release:{...mirror.release,id:"different"}})).toThrow("Transfer identity conflict");
  db.transaction(()=>new InventoryStore(db).recordSeed("torrent:3",4,"acquisition:mirror",new Date().toISOString(),
    [{key:"file:managed:film",id:"managed:film",mayArriveLater:false}],"mirror"))();
  store.exhausted("mirror");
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
  expect(db.query(`SELECT registration_id,offer_key,release_id FROM lifecycle_transfers t
    JOIN lifecycle_source_pairs p ON p.transfer_id=t.id WHERE p.acquisition_id='mirror'`).values())
    .toEqual([[3,"reuse","mirror"]]);
});

test("neither attached alternatives nor mutable catalog receipts replace recorded origins", () => {
  using db = movie([1,2],["shared","movie"]);
  new ReleaseHealthRepo(db).bindMovieVersionSource(1,1);
  const shows = tvCatalog(db);
  db.transaction(() => {
    bindTransfer(db,"tv",6,1);
    // Existing shared inventory, not a new TV import of a movie-owned file.
    const facts = JSON.stringify(tvFacts);
    const id = recordTvVersion(db,shows.target(1)!,6,facts,"now",[{...content("shared"),episodeIds:[10]}]);
    bindTvSource(db,id,6,facts);
  })();
  seed(db,3,"shared");
  seed(db,1,"movie","original-seed");
  const tv = ["torrent:1","managed:shared"];
  const reuse = ["torrent:3","managed:shared"];
  const original = ["torrent:1","managed:movie"];
  expect(links(db)).toEqual([original,tv,reuse]);
  // The same transfer is both an original and a seed. Deduplication of
  // inventory must not hide the second obligation from the retention audit.
  expect(db.query("SELECT file_id FROM lifecycle_seed_consumers ORDER BY file_id").values()).toEqual([["movie"],["shared"]]);
  db.transaction(() => {
    new InventoryStore(db).retractSeed("torrent:1","original-seed");
    expect(links(db)).toEqual([original,tv,reuse]);
    expect(db.query("SELECT file_id FROM lifecycle_seed_consumers").values()).toEqual([["shared"]]);

    db.exec(`INSERT INTO app_state(key,value_json,updated_at)
      VALUES('release-health:movie-version-source:1','{"id":2,"clientId":"b","nativeId":"bb","offerKey":"other"}','now')`);
    const inventory = new InventoryStore(db);
    expect(() => inventory.source("movie:1","movie:4","torrent:2","offer:other")).toThrow("another pinned source");
    expect(() => inventory.source("movie:1","movie:4","torrent:1","offer:other")).toThrow("another pinned source");
    inventory.source("movie:1","movie:4","torrent:1","offer:key");
    bindTransfer(db,"movie",4,3);
    db.exec("UPDATE tv_version_keys SET facts_json='{}' WHERE id=1");
    bindTransfer(db,"tv",6,2);
    expect(links(db)).toEqual([original,tv,reuse]);
    expect(versionDownloads(db,"movie:1")?.map(t => t.id)).toEqual([1]);
    expect(versionDownloads(db,"tv:1")?.map(t => t.id)).toEqual([1]);
    inventory.retractSeed("torrent:3","seed");
    expect(links(db)).toEqual([original,tv]);
  })();
});

const tvFacts = {identityVerified:true,source:{ref:{clientId:"a",nativeId:"aa"}}};

function tvCatalog(db: Database) {
  db.exec(`INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,'show','{}','now');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(10,'a','{}','now');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(1,10)`);
  videoTarget(db,"tv",1,1,"p");
  videoAttempt(db,"tv",1,6);
  return new TvRepo(db, () => {});
}

function unboundTv(key = "key") {
  const db = inventoryDb(key);
  expect(tvCatalog(db).recordVersion(6,tvFacts,[{...content("episode"),episodeIds:[10]}])).toBe(1);
  return db;
}

test("a missing historical offer cannot authorize reuse or prevent an otherwise valid attachment", () => {
  using db = unboundTv("");
  db.transaction(() => bindTransfer(db,"tv",6,1))();
  expect(db.query("SELECT transfer_id FROM lifecycle_acquisition_transfers").values()).toEqual([["torrent:1"]]);
  expect(db.query("SELECT version_id FROM lifecycle_origin_holds WHERE expected_release IS NULL").values()).toEqual([["tv:1"]]);
  expect(links(db)).toEqual([]);
});

test("unbound source references block retirement but cannot be reused until the exact transfer is bound", () => {
  using db = unboundTv();
  const held = () => db.query("SELECT version_id,client_id,native_id FROM lifecycle_origin_holds").values();
  db.exec("UPDATE tv_version_keys SET facts_json='{}' WHERE id=1");
  expect(held()).toEqual([["tv:1","a","aa"]]);
  db.transaction(() => bindTransfer(db,"tv",6,2))();
  expect(held()).toEqual([["tv:1","a","aa"]]);
  expect(versionDownloads(db,"tv:1")).toEqual([]);
  db.transaction(() => bindTransfer(db,"tv",6,1))();
  expect(held()).toEqual([]);
  expect(versionDownloads(db,"tv:1")?.map(t => t.id)).toEqual([1]);
});

test("changing a book component requires exact evidence and removes only stale links", () => {
  using db = bookInventory(inventoryDb());
  const assets = new BookAssets(db, () => {}, () => false);
  const release = new BookReleases(db, () => {}).create({bookId:7,provider:"index",title:"A",
    mediaType:"audio",infoHash:"AA",url:"url",status:"imported"});
  const edition = assets.addManifestation({bookId:7,kind:"audio"});
  const asset = assets.addAsset({bookId:7,manifestationId:edition.id,kind:"single",mime:"audio/mpeg",totalSize:10,
    files:[{path:"audio.mp3",size:10,start:0,end:9,durationMs:100}]});
  const file = assets.getAssetFiles(asset.id)[0]!.id;
  db.transaction(() => {
    const inventory = new InventoryStore(db);
    inventory.claimCustody("torrent:1","book:7");
    bindTransfer(db,"book",release.id,1);
    inventory.recordSeed("torrent:3",3,"reuse","now",[{key:"book-file:" + file,id:"asset:" + file,mayArriveLater:true}]);
  })();
  const source = ["torrent:1","asset:1"];
  const reuse = ["torrent:3","asset:1"];
  expect(links(db)).toEqual([reuse]);
  db.transaction(() => {
    const assets = new BookAssets(db, () => {}, () => false);
    const edition = assets.getManifestation(1)!;
    const versions = new BookVersions(db);
    versions.editContainer(edition,assets.getAsset(1)!,{remove:["asset:1"]});
    db.exec("UPDATE assets SET source_release_id=1 WHERE id=1");
    expect(links(db)).toEqual([reuse]);
    versions.editContainer(edition,assets.getAsset(1)!,{add:["asset:1"]});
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
    expect(db.query("SELECT id FROM asset_file_keys").values()).toEqual([[file]]);
    versions.editContainer(edition,assets.getAsset(1)!,{remove:["asset:1"]});
    db.exec("UPDATE assets SET source_release_id=NULL WHERE id=1");
    versions.editContainer(edition,assets.getAsset(1)!,{add:["asset:1"]});
    expect(links(db)).toEqual([]);
  })();
});
