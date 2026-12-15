import { $ } from "bun";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
import { strict as assert } from "node:assert";
import { openDatabase } from "../src/db";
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
