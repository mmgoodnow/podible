import { $ } from "bun";
import { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { copyFile } from "node:fs/promises";
import { strict as assert } from "node:assert";
import { openDatabase } from "../src/db";
import { archivedWorker, bridge } from "../test/fixtures/application";
import { assets, bookReleases, bookTorrents } from "../src/runtime/persistence/books";
import { operations, startJobs } from "../src/runtime/persistence/jobs";
import { activityReads } from "../src/runtime/persistence/queries";
import { movies, tv } from "../src/runtime/persistence/video";
import path from "node:path";

// Crash both production workers, then retry from the stopped database or
// restore the untouched backup into the exact worker that wrote it.
for (const revision of [38,56] as const) {
  const previous = archivedWorker(revision);
  if (revision === 38) {
    // This worker journals adds only for Transmission client IDs.
    const fixture = path.join(previous,"test/fixtures/movie-services.ts");
    const services = await Bun.file(fixture).text();
    await Bun.write(fixture,services.replaceAll("fixture-client","transmission:00000000-0000-4000-8000-000000000001"));
  }
  for (const key of ["PODIBLE_PREVIOUS_WORKER","PODIBLE_ROLLBACK_WORKER"]) {
    await $`bun test test/integration/movie-upgrade-acceptance.test.ts -t "SQLite RPC upgrade"`
      .env({...process.env,[key]:previous,PODIBLE_UPGRADE_FROM:String(revision)});
  }
}

async function checkMixedLibrary() {
  const video = archivedWorker(38);
  const backup = path.join(video,"original.sqlite");
  const live = path.join(video,"live.sqlite");
  const blocked = path.join(video,"blocked.sqlite");
  const candidate = path.join(video,"candidate.sqlite");
  const oldWorker = `
    import { openDatabase } from "./src/db";
    import { BooksRepo } from "./src/repo";
    import { fixtureMovie, fixtureFacts } from "./test/fixtures/movie-services";
    import { strict as assert } from "node:assert";
    using db = openDatabase(process.env.FIXTURE);
    const repo = new BooksRepo(db);
    const phase = process.env.PHASE;
    if (phase === "create") {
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
      // Only the child download should be due during the old dispatcher's turn.
      const nextRunAt = new Date(Date.now()+3600000).toISOString();
      const enqueue = type => acquisitionId => repo.createJob({ type,payload:{acquisitionId},nextRunAt }).id;
      const film = repo.movies.startAcquisition(movie.targetId,"initial",enqueue("movie_acquire")).acquisition;
      const pack = repo.tv.startAcquisition(tv.targetId,"initial",enqueue("tv_acquire"),tv.requestId).acquisition;
      const file = id => ({id,relativePath:id+".mkv",sizeBytes:100,probe:{}});
      repo.movies.stagePublication(movie.targetId,repo.movies.recordVersion(film.id,fixtureFacts(),[file("film")]),film.id);
      repo.tv.stagePublication(tv.targetId,repo.tv.recordVersion(pack.id,{identityVerified:true},
        [{ ...file("pack"),episodeIds:tv.episodeIds }]));
      repo.movies.bindDownload(film.id,{clientId:"fixture",nativeId:"a".repeat(40)},
        {rootId:"movies",relativePath:"a".repeat(40)},"fixture:film");
      // Simulate retired registrations above the last surviving row.
      db.run("UPDATE sqlite_sequence SET seq=seq+10 WHERE name='torrent_keys'");
      repo.movies.selectVersion(1,1,0);
      repo.tv.promotePublication(1,1,0);
      for (const store of [repo.movies,repo.tv]) {
        store.clearPublication(1,1);
        store.finishAcquisition(1);
      }
    }
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[38]]);
    const file = repo.assets.getAssetFiles(1)[0];
    assert.deepEqual([file.path,file.identity_path,file.size],["book.mp3","original.mp3",12]);
    assert.deepEqual(repo.movies.downloads(1,1).map(t => [t.client_id,t.native_id,t.offer_key]),
      [["fixture","a".repeat(40),"fixture:film"]]);
    assert.equal(repo.movies.target(1).revision,1);
    assert.equal(repo.tv.target(1).revision,1);
    assert.equal(repo.movies.target(1).active_version_id,1);
    assert.equal(repo.tv.activeEpisodes(1).length,2);
    const writer = repo.listReleaseDownloadJobs(2)[0];
    assert.equal(repo.acquisitionParts.requireDestination(writer).manifestationId,2);
    if (phase === "create") {
      assert.equal(writer.status,"queued");
    } else {
      if (phase === "finish") {
        // Resume after the import committed but before the worker acknowledged it.
        repo.bookReleases.setStatus(2,"downloaded");
        const path = process.cwd()+"/book.epub";
        await Bun.write(path,"fixture book");
        repo.assets.addAsset({bookId:1,manifestationId:2,sequenceInManifestation:0,kind:"single",
          sourceReleaseId:2,producerJobId:writer.id,mime:"application/epub+zip",totalSize:12,
          files:[{path,size:12,start:0,end:11,durationMs:0}]});
        const {operationDispatcher} = await import("./src/worker/operation-dispatcher");
        const dispatch = operationDispatcher({repo,getSettings:() => ({...repo.getSettings(),libraryRoot:process.cwd()+"/library"})});
        assert.equal(await dispatch(),true);
        const search = repo.createJob({type:"acquire",bookId:1,payload:{bookId:1,media:["audio","ebook"]}});
        const run = repo.getJobExecution(search.id).run_id;
        const claim = repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000});
        repo.operations.checkpoint(claim,{v:1,book:1,ebook:"queued"},"select");
        repo.operations.advance(claim,() => ({to:"retry",reason:"fixture",limit:1,at:Date.now()}));
      }
      const search = repo.listJobsByType("acquire")[0];
      assert.equal(search.status,"failed");
      assert.deepEqual(db.query("SELECT a.reason,a.status,m.item_id,m.reserved FROM lifecycle_acquisitions a JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id WHERE a.id=? ORDER BY m.item_id")
        .values("discovery:"+search.id),[["discovery","finished","audio:1",1],["discovery","finished","ebook:1",0]]);
      assert.deepEqual(JSON.parse(repo.operations.get(repo.getJobExecution(search.id).run_id).state_json),{v:1,book:1,ebook:"queued"});
      assert.equal(repo.getJob(writer.id).status,"succeeded");
      assert.equal(repo.bookReleases.get(2).status,"imported");
      assert.equal(repo.assets.producerForAsset(2),writer.id);
    }
    assert.equal(repo.bookReleases.get(1).status,"imported");
    for (const family of ["movie","tv"]) {
      const store = family === "movie" ? repo.movies : repo.tv;
      assert.equal(store.publicationAcquisitionId(1),undefined);
      assert.equal(repo.getJob(store.acquisition(1).job_id).type,family + "_acquire");
    }
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
    assert.deepEqual(db.query("PRAGMA integrity_check").values(),[["ok"]]);
    if (phase !== "restore") db.run("VACUUM INTO ?",[process.env.BACKUP]);
  `;
  await $`PHASE=create BACKUP=${blocked} FIXTURE=${live} bun -e ${oldWorker}`.cwd(video);
  bridge(blocked);
  {
    using db = openDatabase(blocked);
    assert.deepEqual(db.query(`SELECT c.id FROM lifecycle_contributions c LEFT JOIN lifecycle_release_sources s
      USING(acquisition_id,release_id) WHERE s.release_id IS NULL OR s.part<>0`).values(),[]);
    assert.deepEqual(db.query("SELECT version_id,item_id,purpose,status FROM lifecycle_publication_reviews").values(),
      [["book:2","ebook:1","upgrade","staged"]]);
    assert.throws(() => startJobs(db), /Unconverted jobs or commands prevent SQLite worker startup/);
  }
  await $`PHASE=finish BACKUP=${backup} FIXTURE=${live} bun -e ${oldWorker}`.cwd(video);
  // Only the marker differs from a viable upgrade. Refuse before touching any pages.
  const unsupported = backup + ".unsupported";
  await copyFile(backup, unsupported);
  {
    using db = new Database(unsupported);
    db.exec("PRAGMA journal_mode=DELETE; UPDATE lifecycle_installation SET revision=37");
  }
  const before = await Bun.file(unsupported).bytes();
  assert.throws(() => openDatabase(unsupported), /Unsupported lifecycle installation/);
  assert.deepEqual(await Bun.file(unsupported).bytes(), before);
  await copyFile(backup,candidate);
  bridge(candidate);
  {
    using original = new Database(backup,{readonly:true});
    using db = openDatabase(candidate);
    const searches = original.query<{job:number; run:string; attempt:string}, []>(`
      SELECT j.id AS job,o.id AS run,j.acquisition_id AS attempt FROM jobs j
      JOIN job_executions e ON e.job_id=j.id JOIN operations o ON o.id=e.run_id
      WHERE j.type='acquire' AND j.book_id=1 AND j.acquisition_id='discovery:'||j.id
        AND o.kind='acquire' AND o.status='failed'`).all();
    assert.equal(searches.length,1);
    const {job:searchJob,run:searchRun,attempt:searchAttempt} = searches[0]!;
    // This backup predates managed layouts. Never authorize creating one on upgrade.
    const projections = new Map([
      ["lifecycle_choice_parts","SELECT choice_id,position,offer,writer_job_id,release_id,transfer_id FROM lifecycle_choice_parts"],
      ["movie_attempt_keys","SELECT id,target_id FROM movie_attempt_keys"],
      ["tv_attempt_keys","SELECT id,target_id,request_id FROM tv_attempt_keys"],
      ["lifecycle_acquisitions",`SELECT a.*,coalesce(m.decision_json,t.decision_json)
        FROM lifecycle_acquisitions a
        LEFT JOIN movie_attempt_keys m ON a.id='movie:'||m.id
        LEFT JOIN tv_attempt_keys t ON a.id='tv:'||t.id`],
      ["torrent_keys","SELECT id,transfer_id,location_json,offer_key,observation_json FROM torrent_keys"],
      ["lifecycle_transfers",`SELECT t.*,k.backend,k.root_path,k.root_token,k.ownership_tag,k.stewardship_binding_json,NULL
        FROM lifecycle_transfers t LEFT JOIN torrent_keys k ON t.id=k.transfer_id`],
      ["book_torrent_owners","SELECT 'torrent:'||torrent_id,'book:'||book_id,created_at FROM book_torrent_owners"],
    ]);
    const destinations = new Map([
      ["lifecycle_version_transfers","SELECT version_id,acquisition_id,transfer_id,part FROM lifecycle_version_origins"],
      ["lifecycle_version_releases","SELECT version_id,acquisition_id,release_id,part FROM lifecycle_version_origins"],
      ["lifecycle_choice_recovery","SELECT name FROM sqlite_schema WHERE name='lifecycle_choice_recovery'"],
      ["assets",`SELECT id,book_id,kind,mime,total_size,duration_ms,source_release_id,import_note,
        manifestation_id,sequence_in_manifestation,created_at,updated_at,import_key FROM assets`],
      ["book_import_outputs",`SELECT c.job_id,a.id FROM assets a JOIN lifecycle_contributions c ON c.id=a.contribution_id`],
      ["lifecycle_writer_destinations",`SELECT job_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first
        FROM lifecycle_contributions WHERE purpose<>'history'`],
      ["app_state",`SELECT key,value_json,updated_at FROM app_state
        UNION ALL SELECT 'book-quality-' || purpose || ':' || (value_json ->> '$.candidateId'),value_json,updated_at
        FROM lifecycle_publication_reviews`],
      ["torrent_keys",`SELECT registration_id,id,location_json,offer_key,observation_json
        FROM lifecycle_transfers WHERE registration_id IS NOT NULL`],
      ["lifecycle_transfers",`SELECT id,client_id,native_id,consumer_manifest,backend,root_path,root_token,
        ownership_tag,stewardship_binding_json,layout_json FROM lifecycle_transfers`],
      ["book_torrent_owners","SELECT * FROM lifecycle_transfer_custody"],
      ["tv_retention_evictions",`SELECT id,plan_json ->> '$.scope.targetId',plan_json ->> '$.commandHash',
        plan_json,job_id,created_at,finished_at,result_json FROM lifecycle_evictions
        WHERE namespace IN ('tv-target','tv-season')`],
      ["retention_evictions","SELECT * FROM lifecycle_evictions WHERE namespace NOT IN ('tv-target','tv-season')"],
    ]);
    // Compare every persisted row, including ownership and publication history.
    for (const { name: table } of original.query<{ name: string }, []>(`SELECT name FROM sqlite_schema WHERE type='table'
        AND name NOT GLOB 'sqlite_*' AND name<>'lifecycle_installation'`).all()) {
      const sql = 'SELECT * FROM "' + table.replaceAll('"','""') + '"';
      const snapshot = original.query(projections.get(table) ?? sql);
      const columns = snapshot.columnNames;
      const expected = snapshot.values().map(row => {
        if (table === "operations" && row[columns.indexOf("id")] === searchRun)
          row[columns.indexOf("state_json")] = JSON.stringify({v:1,book:1});
        if (table === "lifecycle_acquisitions" && row[columns.indexOf("id")] === searchAttempt) {
          assert.equal(row[columns.indexOf("reason")],"discovery");
          row[columns.indexOf("reason")] = "initial";
        }
        return JSON.stringify(row);
      });
      const actual = db.query(destinations.get(table) ?? sql).values().map(row => JSON.stringify(row));
      assert.deepEqual(actual.sort(),expected.sort(),table);
    }
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[56]]);
    assert.deepEqual(db.query("SELECT version_id,item_id,purpose,status FROM lifecycle_publication_reviews").values(),
      [["book:2","ebook:1","upgrade","active"]]);
    assert.deepEqual(db.query("SELECT key FROM app_state WHERE key GLOB 'book-quality-upgrade:*' OR key GLOB 'book-quality-repair:*'").all(),[]);
    assert.deepEqual(db.query("SELECT issued FROM lifecycle_transfer_sequence").values(),
      original.query("SELECT seq FROM sqlite_sequence WHERE name='torrent_keys'").values());
    db.transaction(() => {
      const inventory = new InventoryStore(db);
      const id = "reserved:upgrade", native = "b".repeat(40);
      inventory.register({id,clientId:"upgrade",nativeId:native});
      const next = db.query<{n:number},[]>("SELECT issued+1 AS n FROM lifecycle_transfer_sequence").get()!.n;
      assert.equal(inventory.registerReservedTransfer(id,"upgrade",native,"{}","upgrade"),next);
      assert.deepEqual(db.query("SELECT id FROM lifecycle_transfers WHERE registration_id=?").values(next),[[id]]);
    })();
    assert.deepEqual(db.query("SELECT name FROM sqlite_schema WHERE name='torrent_keys'").all(),[]);
    assert.deepEqual(db.query("SELECT request_id FROM movie_request_origins ORDER BY external_request_id").values(),[[2],[2]]);
    assert.deepEqual(db.query(`SELECT p.acquisition_id,p.release_id,t.client_id,t.native_id
      FROM lifecycle_source_pairs p JOIN lifecycle_transfers t ON t.id=p.transfer_id ORDER BY p.acquisition_id`).values(),
      [["book:2","book:2","fixture-books","e".repeat(40)],["movie:1","offer:fixture:film","fixture","a".repeat(40)]]);
    const jobs = startJobs(db);
    const runs = operations(db);
    const activity = activityReads(db);
    const films = movies(db);
    const shows = tv(db);
    const releases = bookReleases(db);
    const torrents = bookTorrents(db);
    const unpinned = torrents.get("e".repeat(40));
    assert.ok(unpinned);
    assert.throws(() => torrents.members(unpinned), /Missing approved file list/);
    const files = assets(db, jobs);
    assert.deepEqual(activity.decisionCounts(Date.now()),[]);
    assert.equal(activity.decisions([films.acquisition(1)!.job_id!]).size,0);
    assert.deepEqual(db.query(`SELECT name FROM sqlite_schema WHERE name IN
      ('movie_versions','tv_versions','asset_files','releases','managed_content_files','movie_targets','tv_targets','tv_active_episodes','media_torrents')`).all(),[]);
    assert.deepEqual(films.downloads(1,1).map(t => [t.client_id,t.native_id,t.offer_key]),
      [["fixture","a".repeat(40),"fixture:film"]]);
    assert.equal(releases.get(1)?.status,"imported");
    assert.equal(files.producerForAsset(1),null);
    assert.deepEqual(db.query("SELECT 1 FROM lifecycle_versions WHERE coordinator_id IS NOT NULL").all(),[]);
    const writer = jobs.listReleaseDownloadJobs(2)[0]!;
    assert.equal(writer.status,"succeeded");
    assert.equal(releases.get(2)?.status,"imported");
    assert.equal(files.producerForAsset(2),writer.id);
    db.run("UPDATE jobs SET payload_json=NULL WHERE id=?",[writer.id]);
    const historical = jobs.getJob(writer.id)!;
    assert.throws(() => jobs.acquisitionParts.requireDestination(historical), /Not an active writer type/);
    const grant = jobs.acquisitionParts.destination(historical);
    assert.ok(grant);
    assert.deepEqual([grant.manifestationId,grant.sequenceInManifestation,grant.infoHash],[2,0,"e".repeat(40)]);
    const file = files.getAssetFiles(1)[0]!;
    assert.deepEqual([file.path,file.identity_path,file.size],["book.mp3","original.mp3",12]);
    files.relocateAssetFile(file.id,"book.mp3","new.mp3");
    assert.equal(files.getAssetFiles(1)[0]?.identity_path,"original.mp3");
    assert.equal(films.version(1)?.files[0]?.id,"film");
    assert.deepEqual(shows.version(1)?.files[0]?.episodeIds,[1,2]);
    for (const [family,store] of [["movie",films],["tv",shows]] as const) {
      assert.equal(store.publicationAcquisitionId(1),undefined);
      const job = jobs.getJob(store.acquisition(1)!.job_id!)!;
      assert.equal(job.type,family + "_acquire");
      assert.equal(job.status,"queued");
      const operation = runs.get(jobs.getJobExecution(job.id)!.run_id!)!;
      assert.equal(operation.status,"ready");
      assert.equal(operation.due_ms,Date.parse(job.next_run_at!));
    }
    assert.deepEqual(films.publishedItems(films.acquisition(1)!).map(m => m.itemId),["movie:1"]);
    assert.deepEqual(shows.publishedItems(shows.acquisition(1)!).map(m => m.itemId),["tv:1:1","tv:1:2"]);
    assert.equal(films.target(1)?.active_version_id,1);
    assert.equal(films.target(1)?.revision,1);
    assert.equal(shows.target(1)?.revision,1);
    assert.equal(shows.activeEpisodes(1).length,2);
    const search = jobs.listJobsByType("acquire")[0]!;
    assert.equal(search.id,searchJob);
    jobs.retryJob(search.id);
    const resumed = jobs.getJob(search.id)!;
    assert.equal(jobs.assertBookReservation(resumed),"audio");
    assert.equal(jobs.acquisitionScope(resumed).action,"initial");
    assert.equal(jobs.getJobExecution(search.id)!.run_id,searchRun);
    assert.deepEqual(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1")
      .values(searchAttempt),[["audio:1"]]);
    assert.equal(runs.get(searchRun)?.stage,"select");
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
    assert.deepEqual(db.query("PRAGMA integrity_check").values(),[["ok"]]);
  }
  const restored = path.join(video,"restored.sqlite");
  await copyFile(backup,restored);
  await $`PHASE=restore FIXTURE=${restored} bun -e ${oldWorker}`.cwd(video);
  console.log("Revision 38 mixed library upgrade and previous-worker restore passed");
}
await checkMixedLibrary();

await $`bun test test/acceptance/restore.test.ts`;
