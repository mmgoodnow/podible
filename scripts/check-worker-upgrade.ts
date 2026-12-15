import { $ } from "bun";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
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
        repo.createJob({type:"download",bookId:book.id,releaseId:release.id,
          payload:mediaType === "audio" ? {requiresDemand:true} : {}});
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

// Exercise the last worker with version views. Both families deliberately
// have the same numeric IDs and a live publication at the upgrade boundary.
const video = await mkdtemp(path.join(os.tmpdir(), "podible-versions-"));
try {
  const commit = "4647daf99baefb9a0bb267c5450d498977df5ae9";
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
    }
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[20]]);
    for (const family of ["movie","tv"]) {
      assert.deepEqual(db.query("SELECT id,acquisition_id FROM " + family + "_versions").values(),[[1,1]]);
      const store = family === "movie" ? repo.movies : repo.tv;
      assert.equal(store.publicationAcquisitionId(1),1);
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
    assert.deepEqual(db.query("SELECT name FROM sqlite_schema WHERE name IN ('movie_versions','tv_versions')").all(),[]);
    assert.equal(repo.movies.version(1)?.files[0]?.id,"film");
    assert.deepEqual(repo.tv.version(1)?.files[0]?.episodeIds,[1,2]);
    for (const [family,store] of [["movie",repo.movies],["tv",repo.tv]] as const) {
      assert.equal(store.publicationAcquisitionId(1),1);
      assert.equal(repo.getJob(store.acquisition(1)!.job_id!)?.type,family + "_acquire");
    }
    repo.movies.selectVersion(1,1,0);
    repo.tv.promotePublication(1,1,0);
    assert.equal(repo.movies.target(1)?.active_version_id,1);
    assert.equal(repo.tv.activeEpisodes(1).length,2);
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
    assert.deepEqual(db.query("PRAGMA integrity_check").values(),[["ok"]]);
  }
  const restored = path.join(video,"restored.sqlite");
  await copyFile(backup,restored);
  await $`CREATE=no FIXTURE=${restored} bun -e ${oldWorker}`.cwd(video);
  console.log("Revision 20 staged publication upgrade and previous-worker restore passed");
} finally {
  await rm(video,{recursive:true,force:true});
}
