import { $ } from "bun";
import { copyFile, mkdtemp, mkdtempDisposable, rm } from "node:fs/promises";
import { strict as assert } from "node:assert";
import { openDatabase } from "../src/db";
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

// The dual worker above predates shared storage. Exercise the actual
// immediately preceding seed schema too, with its own application binary.
const prior = await mkdtemp(path.join(os.tmpdir(), "podible-seeds-"));
try {
  const commit = "1f76ea0be4bf8881ebefe45bab0b27c16898be40";
  await $`git archive ${commit} src packages package.json bun.lock tsconfig.json | tar -x -C ${prior}`;
  await $`bun install --frozen-lockfile --ignore-scripts`.cwd(prior);
  const backup = path.join(prior,"original.sqlite");
  const candidate = path.join(prior,"candidate.sqlite");
  const oldWorker = `
    import { openDatabase } from "./src/db";
    import { refreshProofs } from "./src/db/lifecycle/file-proofs";
    import { BooksRepo } from "./src/repo";
    import { strict as assert } from "node:assert";
    using db = openDatabase(process.env.FIXTURE);
    if (process.env.CREATE === "yes") db.transaction(() => {
      db.exec("INSERT INTO lifecycle_transfers VALUES('torrent:1','test','hash')");
      db.exec("INSERT INTO torrent_keys(id,location_json,offer_key) VALUES(1,'{}','key')");
      db.exec("INSERT INTO lifecycle_files VALUES('managed:known','fixture',10)");
      db.exec("INSERT INTO managed_content_file_keys(id,probe_json,created_at) VALUES('known','{}','now')");
      db.exec("INSERT INTO cross_seed_file_history VALUES('known',1,'reuse','now'),('later',1,'reuse','now')");
      refreshProofs(db,{torrentId:1});
      const repo = new BooksRepo(db);
      const book = repo.catalog.createBook({title:"Upgrade fixture",author:"Fixture"});
      for (const mediaType of ["audio","ebook"]) {
        const release = repo.bookReleases.create({bookId:book.id,provider:"fixture",title:mediaType,
          infoHash:mediaType[0].repeat(40),mediaType,status:"snatched",url:"fixture"});
        const download = repo.createJob({type:"download",bookId:book.id,releaseId:release.id,
          payload:mediaType === "audio" ? {requiresDemand:true} : {}});
        const producer = mediaType === "audio" ? download :
          repo.createJob({type:"import",bookId:book.id,releaseId:release.id});
        const edition = repo.assets.addManifestation({bookId:book.id,kind:mediaType,preferredScore:-1});
        repo.assets.addAsset({bookId:book.id,manifestationId:edition.id,sourceReleaseId:release.id,
          importKey:"import:"+producer.id,kind:"single",mime:mediaType === "audio" ? "audio/mpeg" : "application/pdf",
          totalSize:10,files:[{path:mediaType,size:10,start:0,end:9,durationMs:0}]});
        repo.bookReleases.setStatus(release.id,"imported");
      }
    })();
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[18]]);
    assert.deepEqual(db.query("SELECT payload_json FROM jobs WHERE type='download' ORDER BY id").values(),
      [[JSON.stringify({requiresDemand:true})],["{}"]]);
    assert.deepEqual(db.query("SELECT count(*) FROM cross_seed_file_history").values(),[[2]]);
    assert.deepEqual(db.query("SELECT * FROM lifecycle_transfer_files").values(),[["torrent:1","managed:known"]]);
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
    assert.deepEqual(db.query("PRAGMA integrity_check").values(),[["ok"]]);
  `;
  await $`CREATE=yes FIXTURE=${backup} bun -e ${oldWorker}`.cwd(prior);
  await copyFile(backup,candidate);
  {
    using db = openDatabase(candidate);
    assert.deepEqual(db.query("SELECT authority FROM lifecycle_acquisitions WHERE id GLOB 'book:*' ORDER BY id").values(),
      [["request"],["unknown"]]);
    const repo = new BooksRepo(db);
    for (const [assetId,type] of [[1,"download"],[2,"import"]] as const) {
      const producer = repo.assets.producerForAsset(assetId)!;
      assert.equal(repo.getJob(producer)?.type,type);
      assert.equal(repo.assets.findAssetByProducer(producer)?.id,assetId);
    }
    assert.deepEqual(db.query("SELECT * FROM lifecycle_transfer_files").values(),[["torrent:1","managed:known"]]);
    assert.deepEqual(db.query("SELECT pending_file FROM lifecycle_seed_files WHERE pending_file IS NOT NULL").values(),
      [["managed:later"]]);
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
    assert.deepEqual(db.query("PRAGMA integrity_check").values(),[["ok"]]);
  }
  // Restore to a clean path so even a stale WAL cannot masquerade as the backup.
  const restored = path.join(prior,"restored.sqlite");
  await copyFile(backup,restored);
  await $`CREATE=no FIXTURE=${restored} bun -e ${oldWorker}`.cwd(prior);
  console.log("Revision 18 seed upgrade and previous-worker restore passed");
} finally {
  await rm(prior,{recursive:true,force:true});
}

// Last workers with version, file, release, publication or transfer views. All three
// families deliberately share numeric IDs at the upgrade boundary.
async function checkMixedLibrary(baseline: 20 | 21 | 22 | 23 | 24 | 25 | 26 | 27 | 28 | 29 | 30 | 31, commit: string) {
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
      if (${baseline} === 27) {
        const {stageBookRepair} = await import("./src/library/quality-state");
        const report = repo.createJob({type:"import",bookId:book.id,releaseId:release.id,payload:{userReportedIssue:true}});
        const candidate = repo.assets.addManifestation({bookId:book.id,kind:"audio",preferredScore:-1});
        stageBookRepair(repo,{bookId:book.id,media:"audio",candidateId:candidate.id,parts:1,reviewJobId:report.id});
      }
      if (${baseline} === 28 || ${baseline} === 31) {
        const infoHash = "e".repeat(40);
        const pending = repo.assets.addManifestation({bookId:book.id,kind:"ebook",preferredScore:${baseline} === 31 ? -2 : 0});
        if (${baseline} === 31) {
          const {stageBookUpgrade} = await import("./src/library/quality-state");
          stageBookUpgrade(repo,{bookId:book.id,media:"ebook",candidateId:pending.id,parts:1,baseline:null,preflight:null});
        }
        const first = repo.bookReleases.create({bookId:book.id,provider:"test",title:"Pending",mediaType:"ebook",
          infoHash,url:"https://example.invalid/pending",status:"snatched"});
        repo.bookTorrents.reserve({infoHash,bookId:book.id,clientId:"fixture-books",rootPath:process.cwd(),rootToken:crypto.randomUUID()});
        repo.bookTorrents.attach(infoHash,first.id);
        repo.createJob({type:"download",releaseId:first.id,bookId:book.id,authorization:"request",
          payload:{infoHash,manifestationId:pending.id,sequenceInManifestation:0}});
      }
      const policy = repo.getSettings().movies.qualityPolicy;
      const movie = repo.movies.request(user.id,fixtureMovie,policy);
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
      if (${baseline} >= 29) {
        repo.movies.selectVersion(1,1,0);
        repo.tv.promotePublication(1,1,0);
        for (const store of [repo.movies,repo.tv]) {
          store.clearPublication(1,1);
          store.finishAcquisition(1);
        }
      }
    }
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[${baseline}]]);
    const file = repo.assets.getAssetFiles(1)[0];
    assert.deepEqual([file.path,file.identity_path,file.size],["book.mp3","original.mp3",12]);
    if (${baseline} <= 22) {
      assert.deepEqual(db.query("SELECT relative_path,size_bytes FROM managed_content_files ORDER BY id").values(),[["film.mkv",100],["pack.mkv",100]]);
      assert.deepEqual(db.query("SELECT provider,status FROM releases").values(),[["test","imported"]]);
    }
    if (${baseline} <= 24)
      assert.deepEqual(db.query("SELECT client_id,native_id,offer_key FROM media_torrents").values(),
        [["fixture","a".repeat(40),"fixture:film"]]);
    else {
      assert.deepEqual(repo.movies.downloads(1,1).map(t => [t.client_id,t.native_id,t.offer_key]),
        [["fixture","a".repeat(40),"fixture:film"]]);
      if (${baseline} === 25)
        assert.deepEqual(db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_job_handoffs'").all(),[]);
      if (${baseline} < 27)
        assert.deepEqual(db.query("SELECT 1 FROM sqlite_schema WHERE name='book_import_outputs'").all(),[]);
      else if (${baseline} === 27) assert.equal(repo.assets.getManifestation(2).preferred_score,-1);
      else if (${baseline} === 28) {
        assert.equal(repo.assets.getManifestation(2).preferred_score,0);
        assert.equal(repo.getJsonState("book-quality-upgrade:2"),null);
        assert.equal(repo.listReleaseDownloadJobs(2)[0].status,"queued");
      }
    }
    if (${baseline} <= 23) {
      assert.deepEqual(db.query("SELECT active_version_id,revision FROM movie_targets").values(),[[null,0]]);
      assert.deepEqual(db.query("SELECT revision FROM tv_targets").values(),[[0]]);
      assert.deepEqual(db.query("SELECT * FROM tv_active_episodes").values(),[]);
    }
    const promoted = ${baseline} >= 29;
    assert.equal(repo.movies.target(1).revision,Number(promoted));
    assert.equal(repo.tv.target(1).revision,Number(promoted));
    if (promoted) {
      assert.equal(repo.movies.target(1).active_version_id,1);
      assert.equal(repo.tv.activeEpisodes(1).length,2);
      assert.equal(db.query("SELECT 1 FROM pragma_table_info('lifecycle_publications') WHERE name='publisher_id'").all().length,
        ${baseline} >= 30 ? 1 : 0);
      assert.equal(db.query("SELECT 1 FROM pragma_table_info('lifecycle_versions') WHERE name='coordinator_id'").all().length,
        ${baseline} >= 31 ? 1 : 0);
      if (${baseline} === 31) {
        assert.equal(JSON.parse(repo.listReleaseDownloadJobs(2)[0].payload_json).manifestationId,2);
        assert.deepEqual(db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_writer_destinations'").all(),[]);
      }
    }
    assert.equal(repo.bookReleases.get(1).status,"imported");
    for (const family of ["movie","tv"]) {
      if (${baseline} === 20) assert.deepEqual(db.query("SELECT id,acquisition_id FROM " + family + "_versions").values(),[[1,1]]);
      const store = family === "movie" ? repo.movies : repo.tv;
      assert.equal(store.publicationAcquisitionId(1),promoted ? undefined : 1);
      assert.equal(repo.getJob(store.acquisition(1).job_id).type,family + "_acquire");
    }
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
    assert.deepEqual(db.query("PRAGMA integrity_check").values(),[["ok"]]);
  `;
  await $`CREATE=yes FIXTURE=${backup} bun -e ${oldWorker}`.cwd(video);
  await copyFile(backup,candidate);
  {
    using db = openDatabase(candidate);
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
    if (baseline === 28 || baseline === 31) {
      const writer = repo.listReleaseDownloadJobs(2)[0]!;
      assert.equal(writer.status,"queued");
      db.run("UPDATE jobs SET payload_json=NULL WHERE id=?",[writer.id]);
      const grant = repo.acquisitionParts!.requireDestination(repo.getJob(writer.id)!);
      assert.deepEqual([grant.manifestationId,grant.sequenceInManifestation,grant.infoHash],[2,0,"e".repeat(40)]);
    }
    if (baseline === 27 || baseline === 28) {
      assert.equal(repo.assets.getManifestation(2)?.preferred_score,-2);
      assert.equal(repo.assets.editions(1).audio?.manifestation.id,1);
    }
    if (baseline === 28) {
      const intent = repo.getJsonState<{parts:number;status:string}>("book-quality-upgrade:2");
      assert.deepEqual([intent?.parts,intent?.status],[1,"staged"]);
      assert.equal(repo.listReleaseDownloadJobs(2)[0]?.status,"queued");
      assert.equal(repo.assets.editions(1).ebook,null);
    }
    const file = repo.assets.getAssetFiles(1)[0]!;
    assert.deepEqual([file.path,file.identity_path,file.size],["book.mp3","original.mp3",12]);
    repo.assets.relocateAssetFile(file.id,"book.mp3","new.mp3");
    assert.equal(repo.assets.getAssetFiles(1)[0]?.identity_path,"original.mp3");
    assert.equal(repo.movies.version(1)?.files[0]?.id,"film");
    assert.deepEqual(repo.tv.version(1)?.files[0]?.episodeIds,[1,2]);
    for (const [family,store] of [["movie",repo.movies],["tv",repo.tv]] as const) {
      assert.equal(store.publicationAcquisitionId(1),baseline >= 29 ? undefined : 1);
      assert.equal(repo.getJob(store.acquisition(1)!.job_id!)?.type,family + "_acquire");
    }
    if (baseline < 29) {
      repo.movies.selectVersion(1,1,0);
      repo.tv.promotePublication(1,1,0);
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
  console.log("Revision " + baseline + " mixed library upgrade and previous-worker restore passed");
}

await checkMixedLibrary(20,"4647daf99baefb9a0bb267c5450d498977df5ae9");
await checkMixedLibrary(21,"e776cb1a3e8db982681d6f9f5eb677f46017024a");
await checkMixedLibrary(22,"d9939eb1228b4ad8c62a29a6650c40247f963c3f");
await checkMixedLibrary(23,"f01f7f3b7c94a9a52cbb9beffa5b14a005952f53");
await checkMixedLibrary(24,"8b83534d9c59deecb5982a3bf0f96d12b73d4e23");
await checkMixedLibrary(25,"0070ead4e581cceaeab2e21e96021cfbdd92c2e0");
await checkMixedLibrary(26,"45301b1d03bd40ececdb7ab43e191e0861c6e317");
await checkMixedLibrary(27,"39951811dd8974067ab2af1eb01d2e85a36efc31");
await checkMixedLibrary(28,"42160bb51c4c75c5d97c2b7e6b35366613ecdbbb");
await checkMixedLibrary(29,"26179d8b96a44b738f3c25af506e918e0f692ed9");
await checkMixedLibrary(30,"aed9db3b6d874d26561356dc351a8bc31e0b7713");
await checkMixedLibrary(31,"31b64bce943edfa55929dff1d255bcca669ff58e");
