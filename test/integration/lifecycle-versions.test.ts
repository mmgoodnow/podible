import { videoAttempt, videoTarget } from "../fixtures/current-inventory";
import { requests } from "../../src/db/lifecycle/demand";
import { directSuspensions } from "@podible/lifecycle/schema";
import { VersionStore } from "@podible/lifecycle/store";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { expect, test } from "bun:test";
import { LifecycleStore } from "@podible/lifecycle/store";
import { bridge } from "../fixtures/application";
import { Database } from "bun:sqlite";
import { initializeApplication, openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const now = "2026-12-14T00:00:00.000Z";

function fixture(split = false) {
  const db = openDatabase(":memory:");
  const repo = testStores(db);
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"one",username:"one"});
  const bookId = repo.catalog.createBook({title:"Atlas",author:"One",addedByUserId:user.id}).id;
  db.exec(`
    INSERT INTO sqlite_sequence(name,seq) VALUES('book_offers',7);
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,42,'{}','then');
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,'show','{}','then');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(10,'one','{}','then'),(11,'two','{}','then');
    INSERT INTO tv_entry_episodes VALUES(1,10),(1,11);
  `);
  const release = (hash:string) => repo.bookReleases.create({bookId,title:"Atlas",provider:"indexer",
    mediaType:"audio",infoHash:hash.repeat(40),url:"fixture",status:"imported"}).id;
  const first = release("a"), last = split ? release("b") : first;
  for (const kind of ["audio","audio","ebook"] as const) repo.assets.addManifestation({bookId,kind});
  for (const [manifestationId,sequenceInManifestation,path,size,sourceReleaseId] of [
    [1,2,"third.mp3",30,last],[1,1,"second.mp3",20,first],[1,0,"first.mp3",10,first],
    [2,0,"other.mp3",40,null],[3,0,"story.pdf",50,null],
  ] as const) repo.assets.addAsset({bookId,manifestationId,sequenceInManifestation,sourceReleaseId,
    kind:"single",mime:manifestationId===3?"application/pdf":"audio/mpeg",totalSize:size,
    files:[{path,size,start:0,durationMs:50,end:size}]});
  videoTarget(db,"movie",1,4,"default");
  videoTarget(db,"movie",1,5,"other");
  videoTarget(db,"tv",1,4,"default");
  repo.jobs.transaction(() => {
    const demand = requests(db);
    const movie = demand.request({family:"movies",scopeId:4,userId:user.id,source:"direct",requestKey:"direct",at:now});
    demand.withdraw("movies",movie,now);
    demand.request({family:"tv",scopeId:4,userId:user.id,source:"direct",requestKey:"season",episodeIds:[10,11],at:now});
  });
  for (const kind of ["movie","tv"] as const) videoAttempt(db,kind,4,7);
  const file = (id:string,sizeBytes:number) => ({id,relativePath:id+".mkv",sizeBytes,probe:{}});
  const facts = {identityVerified:true,cut:null,source:"web" as const,width:1920,height:1080,videoCodec:"h264",
    dynamicRange:null,audioLanguages:[],proper:null};
  const movie = repo.movies.recordVersion(7,{...facts,width:1280,height:720},[{...file("1",100),relativePath:"movie.mkv"}]);
  publishFixtureMovie(repo.movies,5,movie,0);
  const show = repo.tv.recordVersion(7,{...facts,width:1280,height:720},[{...file("old",500),episodeIds:[10]}]);
  repo.jobs.transaction(() => {
    const versions = new VersionStore(db);
    versions.publish("movie:4","movie:"+movie);
    versions.publish("tv:4:10","tv:"+show);
  });
  repo.movies.finishAcquisition(7);
  repo.tv.finishAcquisition(7);
  for (const kind of ["movie","tv"] as const) videoAttempt(db,kind,4,8,"upgrade");
  repo.movies.stagePublication(4,repo.movies.recordVersion(8,facts,[file("upgrade",200)]));
  repo.tv.stagePublication(4,repo.tv.recordVersion(8,facts,[
    {...file("pair",300),episodeIds:[10,11]}, {...file("part",400),episodeIds:[11]},
  ]));
  return db;
}

test("a missing manifest blocks publication and partial edits but not explicit clearing", () => {
  using db = fixture();
  const item = "audio:1", version = "book:1";
  const publish = db.transaction((id:string|null) => new VersionStore(db).publish(item,id));
  const remove = db.transaction((files:string[]) => new VersionStore(db).spliceFiles(version,item,0,files,[]));
  const files = db.query("SELECT file_id FROM lifecycle_version_files WHERE version_id=? ORDER BY sequence");
  expect(db.run("UPDATE lifecycle_versions SET file_manifest=NULL WHERE id=? AND file_manifest IS NOT NULL", [version]).changes).toBe(1);

  publish(null);
  expect(() => publish(version)).toThrow("Incomplete version membership");
  expect(db.query("SELECT version_id FROM lifecycle_publications WHERE item_id=?").get(item)).toBeNull();
  expect(() => remove(["asset:3"])).toThrow("Incomplete version membership");
  expect(files.values(version)).toEqual([["asset:3"],["asset:2"],["asset:1"]]);
  remove(["asset:3","asset:2","asset:1"]);
  expect(files.values(version)).toEqual([]);
  expect(db.query("SELECT file_manifest FROM lifecycle_versions WHERE id=?").get(version)).toEqual({file_manifest:expect.any(String)});
});

test("an unsealed staged version can be cleared but not shared with another policy", () => {
  using db = fixture();
  db.run("UPDATE lifecycle_versions SET file_manifest=NULL WHERE id='movie:2'");
  db.transaction(() => new VersionStore(db).clear("movie:4","movie:2"))();
  expect(VersionStore.batch(db,"movie:4")).toBeNull();
  expect(() => db.transaction(() => new VersionStore(db).share("movie:2","movie:4","movie:5"))())
    .toThrow("Incomplete version membership");
  expect(db.query("SELECT item_id FROM lifecycle_version_items WHERE version_id='movie:2'").values()).toEqual([["movie:4"]]);
});

test("use belongs to the served edition and counts days rather than range requests", () => {
  using db = fixture();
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

for (const scope of ["movie:4","tv:4"]) test("upgrade refuses an unproven pending selection: "+scope,()=>{
  using db = fixture();
  db.run("UPDATE lifecycle_installation SET revision=55");
  db.run("DELETE FROM lifecycle_events WHERE event=?",["promotion:"+scope]);
  const before = db.query("SELECT * FROM lifecycle_publications ORDER BY item_id,status").all();
  const root = mkdtempSync(join(tmpdir(),"pending-"));
  try {
    const file = join(root,"backup.sqlite");
    db.run("VACUUM INTO ?",[file]);
    expect(()=>bridge(file)).toThrow("Finish or abort this publication with the previous worker");
    using intact = new Database(file,{readonly:true});
    expect(intact.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[55]]);
    expect(intact.query("SELECT * FROM lifecycle_publications ORDER BY item_id,status").all()).toEqual(before);
    expect(intact.query("SELECT 1 FROM lifecycle_events WHERE event=?").get("promotion:"+scope)).toBeNull();
  } finally { rmSync(root,{recursive:true,force:true}); }
});

test("restart preserves fully promoted batches for acknowledgement without minting grants",()=>{
  using db = fixture();
  const repo = testStores(db);
  repo.movies.selectVersion(4,2,0,{verified:["movie:4"]});
  repo.tv.promotePublication(4,2,0,{verified:["tv:4:10","tv:4:11"],verifiedSeasonPack:true});
  db.exec("DELETE FROM lifecycle_events WHERE event LIKE 'promotion:%'");
  initializeApplication(db);
  expect(db.query("SELECT 1 FROM lifecycle_events WHERE event LIKE 'promotion:%'").all()).toEqual([]);
  repo.movies.clearPublication(4,2);
  repo.tv.clearPublication(4,2);
  expect(db.query("SELECT * FROM lifecycle_publication_intents").all()).toEqual([]);
});

test("mixed catalog reopens with only one writable request and attempt history", () => {
  using source = fixture();
  const directory = mkdtempSync(join(tmpdir(), "application-test-"));
  try {
    const path = join(directory, "app.sqlite");
    writeFileSync(path, source.serialize());
    using db = openDatabase(path);
    const repo = testStores(db);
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
    expect(() => repo.movies.selectVersion(4,2,1, {verified:["movie:4"]})).toThrow("changed during publication");
    expect(() => repo.tv.promotePublication(4,2,1, {verified:["tv:4:10","tv:4:11"],verifiedSeasonPack:true})).toThrow("expected revision");
    expect(store.item("movie:4")).toMatchObject({ active: "movie:1", staged: "movie:2" });
    expect(store.item("tv:4:10")).toMatchObject({ active: "tv:1", staged: "tv:2" });
    repo.movies.selectVersion(4,2,0, {verified:["movie:4"]});
    repo.tv.promotePublication(4,2,0, {verified:["tv:4:10","tv:4:11"],verifiedSeasonPack:true});
    // Crash after selecting but before acknowledging. Repeating the selection
    // must not change revisions or touch a second policy on the same movie.
    repo.movies.selectVersion(4,2,0, {verified:["movie:4"]});
    repo.tv.promotePublication(4,2,0, {verified:["tv:4:10","tv:4:11"],verifiedSeasonPack:true});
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

test("records ordered library versions, policy-specific movie selections and exact TV coverage", () => {
  using db = fixture();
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
    { id: "book:1", acquisition_id: "book:8", created_at: expect.any(String) },
    { id: "book:2", acquisition_id: null, created_at: expect.any(String) },
    { id: "book:3", acquisition_id: null, created_at: expect.any(String) },
    { id: "movie:1", acquisition_id: "movie:7", created_at: expect.any(String) },
    { id: "movie:2", acquisition_id: "movie:8", created_at: expect.any(String) },
    { id: "tv:1", acquisition_id: "tv:7", created_at: expect.any(String) },
    { id: "tv:2", acquisition_id: "tv:8", created_at: expect.any(String) },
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
    ["audio:1", "book:1", "active"], ["ebook:1", "book:3", "active"],
    ["movie:4", "movie:1", "active"], ["movie:4", "movie:2", "staged"], ["movie:5", "movie:1", "active"],
    ["tv:4:10", "tv:1", "active"], ["tv:4:10", "tv:2", "staged"], ["tv:4:11", "tv:2", "staged"],
  ]);
});

test("shared items continue through the same commands without family tables", () => {
  using db = fixture();
  db.exec(`DELETE FROM lifecycle_publications WHERE status='staged';
    DELETE FROM lifecycle_publication_intents;
    UPDATE lifecycle_acquisitions SET status='finished',finished_at=created_at;`);
  // Keep only shared lifecycle tables and the two job identity columns
  // needed for writer grants. No family tables or payloads can help.
  db.exec("PRAGMA foreign_keys=OFF");
  expect(db.query("SELECT id FROM jobs").all()).toEqual([]);
  const legacy = db.query<{ name: string }, []>(`SELECT name FROM sqlite_schema WHERE type='table'
    AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'lifecycle_%' AND name NOT IN ('retention_resources','app_state')`).all();
  db.exec("DELETE FROM app_state");
  for (const { name } of legacy) db.exec('DROP TABLE "' + name.replaceAll('"', '""') + '"');
  db.exec(`DROP VIEW lifecycle_suspensions; DROP TABLE lifecycle_tv_items; CREATE VIEW lifecycle_suspensions AS ${directSuspensions}`);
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

test("does not pick one release for a book assembled from several acquisitions", () => {
  using db = fixture(true);
  expect(db.query("SELECT acquisition_id FROM lifecycle_versions WHERE id='book:1'").get()).toEqual({ acquisition_id: null });
  expect(db.query("SELECT file_id,acquisition_id FROM lifecycle_file_sources WHERE version_id='book:1' ORDER BY file_id").values())
    .toEqual([["asset:1","book:9"],["asset:2","book:8"],["asset:3","book:8"]]);
});

test("keeps empty and pending singleton manifestations unpublished", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Atlas",author:"One"}).id;
  const pending = repo.assets.addManifestation({bookId,kind:"audio",preferredScore:-2});
  repo.assets.addManifestation({bookId,kind:"ebook"});
  repo.assets.addAsset({bookId,manifestationId:pending.id,kind:"single",mime:"audio/mpeg",totalSize:10,
    files:[{path:"first.mp3",size:10,start:0,durationMs:50,end:10}]});
  expect(db.query("SELECT id FROM lifecycle_versions ORDER BY id").values()).toEqual([["book:1"], ["book:2"]]);
  expect(db.query("SELECT item_id FROM lifecycle_publications WHERE version_id LIKE 'book:%'").all()).toEqual([]);
});
