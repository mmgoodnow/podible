import { $ } from "bun";
import { Database } from "bun:sqlite";
import { copyFile, mkdtemp, mkdtempDisposable, rm } from "node:fs/promises";
import { strict as assert } from "node:assert";
import { openDatabase } from "../src/db";
import { prepareMultipart } from "./prepare-multipart";
import { BooksRepo } from "../src/repo";
import os from "node:os";
import path from "node:path";

// Last dual worker, running its native operations path. Its dependencies and
// workspace packages must never resolve through the current checkout.
const revision = "dfd14bdbd7e486788e44cfa388a1b2f9767aa8fe";
const previous = await mkdtemp(path.join(os.tmpdir(), "podible-previous-"));
try {
  await $`git archive ${revision} src packages test/fixtures patches package.json bun.lock tsconfig.json | tar -x -C ${previous}`;
  await $`bun install --frozen-lockfile --ignore-scripts`.cwd(previous);
  await $`PODIBLE_PREVIOUS_WORKER=${previous} bun test test/integration/movie-upgrade-acceptance.test.ts -t "SQLite RPC upgrade"`;
  await $`PODIBLE_ROLLBACK_WORKER=${previous} bun test test/integration/movie-upgrade-acceptance.test.ts -t "SQLite RPC upgrade"`;
} finally {
  await rm(previous, { recursive: true, force: true });
}

// Cyprus cut over on this image. Exercise its actual binary and untouched backup.
async function checkMixedLibrary() {
  const commit = "2dd217dcdc6aceb7e1109e210224a29f3162872f";
  await using scratch = await mkdtempDisposable(path.join(os.tmpdir(), "podible-versions-"));
  const video = scratch.path;
  await $`git archive ${commit} src packages test/fixtures package.json bun.lock tsconfig.json | tar -x -C ${video}`;
  await $`bun install --frozen-lockfile --ignore-scripts`.cwd(video);
  const backup = path.join(video,"original.sqlite");
  const candidate = path.join(video,"candidate.sqlite");
  const oldWorker = `
    import { openDatabase } from "./src/db";
    import { BooksRepo } from "./src/repo";
    import { fixtureMovie, fixtureFacts } from "./test/fixtures/movie-services";
    import { strict as assert } from "node:assert";
    using db = openDatabase(process.env.FIXTURE);
    const repo = new BooksRepo(db);
    if (process.env.CREATE === "yes") {
      repo.ensureSettings();
      const user = repo.identity.upsertUser({ provider:"local",providerUserId:"fixture",username:"fixture",isAdmin:true });
      const book = repo.catalog.createBook({title:"Fixture",author:"Example"});
      const release = repo.bookReleases.create({bookId:book.id,provider:"test",title:"Fixture",mediaType:"audio",
        infoHash:"abc123",url:"https://example.invalid/test",status:"imported"});
      const edition = repo.assets.addManifestation({bookId:book.id,kind:"audio"});
      repo.assets.addAsset({bookId:book.id,manifestationId:edition.id,kind:"single",mime:"audio/mpeg",
        sourceReleaseId:release.id,totalSize:12,files:[{path:"original.mp3",size:12,start:0,end:11,durationMs:42}]});
      repo.assets.relocateAssetFile(1,"original.mp3","book.mp3");
      const infoHash = "e".repeat(40);
      const pending = repo.assets.addManifestation({bookId:book.id,kind:"ebook",preferredScore:-2});
      const {stageBookUpgrade} = await import("./src/library/quality-state");
      stageBookUpgrade(repo,{bookId:book.id,media:"ebook",candidateId:pending.id,parts:1,baseline:null,preflight:null});
      const first = repo.bookReleases.create({bookId:book.id,provider:"test",title:"Pending",mediaType:"ebook",
        infoHash,url:"https://example.invalid/pending",status:"snatched"});
      repo.bookTorrents.reserve({infoHash,bookId:book.id,clientId:"fixture-books",rootPath:process.cwd(),rootToken:crypto.randomUUID()});
      repo.bookTorrents.attach(infoHash,first.id);
      repo.createJob({type:"download",releaseId:first.id,bookId:book.id,authorization:"request",
        payload:{infoHash,manifestationId:pending.id,sequenceInManifestation:0}});
      const policy = repo.getSettings().movies.qualityPolicy;
      const movie = repo.movies.request(user.id,fixtureMovie,policy);
      const viewer = repo.identity.upsertUser({provider:"local",providerUserId:"seerr-viewer",username:"viewer",isAdmin:false});
      const external = repo.movies.request(viewer.id,fixtureMovie,policy);
      repo.movieSeerr.start("fixture",0,new Date().toISOString());
      for (const id of [11,12]) repo.movieSeerr.attach("fixture",{id},external.requestId);
      const episodes = [1,2].map(n => ({ key:"tvdb:" + n,title:"Part " + n,airDate:"2020-01-01",runtimeMinutes:20,
        numbering:[{scheme:"tvdb:aired",season:1,episode:n,absolute:n}] }));
      const tv = repo.tv.request(user.id,{ key:"tvdb:42",tvdbId:42,tmdbId:null,title:"Fixture",year:2020,
        aliases:[],anime:false,relations:[],episodes },policy,episodes.map(e => e.key));
      const enqueue = type => acquisitionId => repo.createJob({ type,payload:{acquisitionId} }).id;
      const film = repo.movies.startAcquisition(movie.targetId,"initial",enqueue("movie_acquire")).acquisition;
      const pack = repo.tv.startAcquisition(tv.targetId,"initial",enqueue("tv_acquire"),tv.requestId).acquisition;
      const file = id => ({id,relativePath:id+".mkv",sizeBytes:100,probe:{}});
      repo.movies.stagePublication(movie.targetId,repo.movies.recordVersion(film.id,fixtureFacts(),[file("film")]),film.id);
      repo.tv.stagePublication(tv.targetId,repo.tv.recordVersion(pack.id,{identityVerified:true},
        [{ ...file("pack"),episodeIds:tv.episodeIds }]));
      repo.movies.bindDownload(film.id,{clientId:"fixture",nativeId:"a".repeat(40)},
        {rootId:"movies",relativePath:"a".repeat(40)},"fixture:film");
      repo.movies.selectVersion(1,1,0);
      repo.tv.promotePublication(1,1,0);
      for (const store of [repo.movies,repo.tv]) {
        store.clearPublication(1,1);
        store.finishAcquisition(1);
      }
    }
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[31]]);
    const file = repo.assets.getAssetFiles(1)[0];
    assert.deepEqual([file.path,file.identity_path,file.size],["book.mp3","original.mp3",12]);
    assert.deepEqual(repo.movies.downloads(1,1).map(t => [t.client_id,t.native_id,t.offer_key]),
      [["fixture","a".repeat(40),"fixture:film"]]);
    assert.equal(repo.movies.target(1).revision,1);
    assert.equal(repo.tv.target(1).revision,1);
    assert.equal(repo.movies.target(1).active_version_id,1);
    assert.equal(repo.tv.activeEpisodes(1).length,2);
    assert.equal(JSON.parse(repo.listReleaseDownloadJobs(2)[0].payload_json).manifestationId,2);
    assert.deepEqual(db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_writer_destinations'").all(),[]);
    assert.equal(repo.bookReleases.get(1).status,"imported");
    for (const family of ["movie","tv"]) {
      const store = family === "movie" ? repo.movies : repo.tv;
      assert.equal(store.publicationAcquisitionId(1),undefined);
      assert.equal(repo.getJob(store.acquisition(1).job_id).type,family + "_acquire");
    }
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
    assert.deepEqual(db.query("PRAGMA integrity_check").values(),[["ok"]]);
    if (process.env.CREATE==="yes") db.run("VACUUM INTO ?",[process.env.BACKUP]);
  `;
  await $`CREATE=yes BACKUP=${backup} FIXTURE=${path.join(video,"live.sqlite")} bun -e ${oldWorker}`.cwd(video);
  const unprepared = path.join(video,"unprepared.sqlite");
  await copyFile(backup,unprepared);
  assert.throws(()=>openDatabase(unprepared),/Prepare a copy/);
  prepareMultipart(backup,candidate);
  assert.throws(()=>prepareMultipart(backup,candidate),/Destination exists/);
  {
    using original = new Database(backup,{readonly:true});
    using db = openDatabase(candidate);
    // Existing version sources acquire part zero. Every previously stored row,
    // including commands, ownership and publication history, must survive.
    for (const [table] of original.query<[string],[]>(`SELECT name FROM sqlite_schema WHERE type='table'
        AND name NOT GLOB 'sqlite_*' AND name<>'lifecycle_installation'`).values()) {
      const sql = 'SELECT * FROM "' + table.replaceAll('"','""') + '"';
      const rows = (source:Database) => source.query(sql).values().map(row => JSON.stringify(row)).sort();
      const expanded = ["lifecycle_file_sources","lifecycle_version_transfers","lifecycle_version_releases"].includes(table);
      const expected = rows(original).map(row => {
        if (table === "movie_request_keys") {
          const key = JSON.parse(row);
          return JSON.stringify([...key,key[0] === 1 ? "direct" : "imported:2"]);
        }
        return expanded ? JSON.stringify([...JSON.parse(row),0]) : row;
      });
      if (table==="tv_retention_evictions") {
        const actual = db.query(`SELECT id,plan_json ->> '$.scope.targetId',plan_json ->> '$.commandHash',
          plan_json,job_id,created_at,finished_at,result_json FROM retention_evictions
          WHERE namespace IN ('tv-target','tv-season')`).values();
        assert.deepEqual(actual.map(row=>JSON.stringify(row)).sort(),expected.sort(),table);
      } else if (table==="retention_evictions") {
        const actual = db.query("SELECT * FROM retention_evictions WHERE namespace NOT IN ('tv-target','tv-season')").values();
        assert.deepEqual(actual.map(row=>JSON.stringify(row)).sort(),expected.sort(),table);
      } else assert.deepEqual(rows(db),expected.sort(),table);
    }
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[38]]);
    assert.deepEqual(db.query("SELECT request_id FROM movie_request_origins ORDER BY external_request_id").values(),[[2],[2]]);
    assert.deepEqual(db.query(`SELECT p.acquisition_id,p.release_id,t.client_id,t.native_id
      FROM lifecycle_source_pairs p JOIN lifecycle_transfers t ON t.id=p.transfer_id ORDER BY p.acquisition_id`).values(),
      [["book:2","book:2","fixture-books","e".repeat(40)],["movie:1","offer:fixture:film","fixture","a".repeat(40)]]);
    const repo = new BooksRepo(db);
    assert.deepEqual(repo.activityReads.decisionCounts(Date.now()),[]);
    assert.equal(repo.activityReads.decisions([repo.movies.acquisition(1)!.job_id!]).size,0);
    assert.deepEqual(db.query(`SELECT name FROM sqlite_schema WHERE name IN
      ('movie_versions','tv_versions','asset_files','releases','managed_content_files','movie_targets','tv_targets','tv_active_episodes','media_torrents')`).all(),[]);
    assert.deepEqual(repo.movies.downloads(1,1).map(t => [t.client_id,t.native_id,t.offer_key]),
      [["fixture","a".repeat(40),"fixture:film"]]);
    assert.equal(repo.bookReleases.get(1)?.status,"imported");
    assert.equal(repo.assets.producerForAsset(1),null);
    assert.deepEqual(db.query("SELECT 1 FROM lifecycle_versions WHERE coordinator_id IS NOT NULL").all(),[]);
    const writer = repo.listReleaseDownloadJobs(2)[0]!;
    assert.equal(writer.status,"queued");
    db.run("UPDATE jobs SET payload_json=NULL WHERE id=?",[writer.id]);
    const grant = repo.acquisitionParts!.requireDestination(repo.getJob(writer.id)!);
    assert.deepEqual([grant.manifestationId,grant.sequenceInManifestation,grant.infoHash],[2,0,"e".repeat(40)]);
    const file = repo.assets.getAssetFiles(1)[0]!;
    assert.deepEqual([file.path,file.identity_path,file.size],["book.mp3","original.mp3",12]);
    repo.assets.relocateAssetFile(file.id,"book.mp3","new.mp3");
    assert.equal(repo.assets.getAssetFiles(1)[0]?.identity_path,"original.mp3");
    assert.equal(repo.movies.version(1)?.files[0]?.id,"film");
    assert.deepEqual(repo.tv.version(1)?.files[0]?.episodeIds,[1,2]);
    for (const [family,store] of [["movie",repo.movies],["tv",repo.tv]] as const) {
      assert.equal(store.publicationAcquisitionId(1),undefined);
      assert.equal(repo.getJob(store.acquisition(1)!.job_id!)?.type,family + "_acquire");
    }
    assert.deepEqual(repo.movies.publishedItems(repo.movies.acquisition(1)!).map(m => m.itemId),["movie:1"]);
    assert.deepEqual(repo.tv.publishedItems(repo.tv.acquisition(1)!).map(m => m.itemId),["tv:1:1","tv:1:2"]);
    assert.equal(repo.movies.target(1)?.active_version_id,1);
    assert.equal(repo.movies.target(1)?.revision,1);
    assert.equal(repo.tv.target(1)?.revision,1);
    assert.equal(repo.tv.activeEpisodes(1).length,2);
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
    assert.deepEqual(db.query("PRAGMA integrity_check").values(),[["ok"]]);
  }
  const restored = path.join(video,"restored.sqlite");
  await copyFile(backup,restored);
  await $`CREATE=no FIXTURE=${restored} bun -e ${oldWorker}`.cwd(video);
  console.log("Revision 31 mixed library upgrade and previous-worker restore passed");
}
await checkMixedLibrary();

// The cutover image predates multipart staging. Exercise an actual pending
// version from the last build that recorded synthetic contributors.
async function checkMultipart() {
  const commit = "3c88b8165874a458f60ec5a242cb3bc2c7412a77";
  await using scratch = await mkdtempDisposable(path.join(os.tmpdir(),"podible-parts-"));
  const dir = scratch.path;
  await $`git archive ${commit} src packages package.json bun.lock tsconfig.json | tar -x -C ${dir}`;
  await $`bun install --frozen-lockfile --ignore-scripts`.cwd(dir).quiet();
  const previous = `
    import { strict as assert } from "node:assert";
    import { openDatabase } from "./src/db";
    import { BooksRepo } from "./src/repo";
    import { linkJob } from "./src/db/lifecycle/job-links";
    using db = openDatabase(process.env.FIXTURE);
    const repo = new BooksRepo(db), store = repo.itemJobs.store;
    const acquisitionId = "parent", versionId = "version:parent";
    if (process.env.CREATE==="yes") repo.transaction(() => {
      store.request({id:"request",userId:1,workId:"album",family:"album",
        items:[{id:"track",format:"audio",policyKey:"standard"}]});
      store.begin({id:acquisitionId,reason:"initial",itemIds:["track"]});
      const writer = repo.createJob({type:"item_lifecycle",payload:{v:1,id:acquisitionId,action:"initial",workId:"album"}}).id;
      linkJob(db,writer,acquisitionId);
      const id = "choice:1:0", offers = ["z","a"];
      repo.acquisitionParts.start({id,owner:writer,offers});
      const sources = offers.map((offer,position) => {
        const transferId = "transfer:"+offer;
        store.attach({acquisitionId,release:{id:offer,provider:"fixture",externalId:offer},
          transfer:{id:transferId,clientId:"client",nativeId:offer}});
        repo.acquisitionParts.bind({id,writer,position,offer,release:offer,transfer:transferId});
        return {transferId,releaseId:offer,fileIds:position ? ["a"] : ["z1","z2"]};
      });
      const files = sources.flatMap(s=>s.fileIds.map(id=>({id,path:"/"+id,sizeBytes:10})));
      store.stage({acquisitionId,versionId,releaseId:"z",transferId:"transfer:z",sources,items:[{itemId:"track",files}]});
      repo.acquisitionParts.linkVersion(id,writer,versionId);
    });
    assert.deepEqual(store.versionSources(versionId,acquisitionId).map(s=>s.fileIds),[["z1","z2"],["a"]]);
    if (process.env.CREATE==="yes") db.exec("VACUUM INTO 'backup.sqlite'");
  `;
  await $`CREATE=yes FIXTURE=original.sqlite bun -e ${previous}`.cwd(dir);
  const candidate = path.join(dir,"candidate.sqlite");
  prepareMultipart(path.join(dir,"backup.sqlite"),candidate);
  using db = openDatabase(candidate);
  const { store, retirement } = new BooksRepo(db).itemJobs;
  assert.deepEqual(store.versionSources("version:parent","parent").map(s=>s.fileIds),[["z1","z2"],["a"]]);
  store.activate("version:parent",["track"]);
  assert.equal(store.reuseFiles(["track"]).get("track")!.length,3);
  store.withdraw("request",1);
  assert.deepEqual(retirement.candidates("album").map(t=>t.id),["transfer:a","transfer:z"]);
  await $`CREATE=no FIXTURE=backup.sqlite bun -e ${previous}`.cwd(dir);
  console.log("Revision 34 multipart upgrade and previous-worker restore passed");
}
await checkMultipart();
