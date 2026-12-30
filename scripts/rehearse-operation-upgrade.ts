import { strict as assert } from "node:assert";
import { execFileSync } from "node:child_process";
import { copyFile, lstat, realpath } from "node:fs/promises";
import path from "node:path";
import { Database } from "bun:sqlite";
import { openDatabase } from "../src/db";
import { forceReflink } from "../src/media/file-views";
import { operationDispatcher } from "../src/worker/operation-dispatcher";
import { archivedWorker } from "../test/fixtures/application";
import { testStores } from "../test/fixtures/stores";

// Exercise the exact previous release in a separate checkout and process.
// Only closed copies cross this boundary. Always restore the old worker
// from its untouched backup, never against the converted SQLite database.
const previous = archivedWorker(61);
const backup = path.join(previous, "backup.sqlite");
const candidate = path.join(previous, "candidate.sqlite");
const rollback = path.join(previous, "rollback.sqlite");
const unsafe = path.join(previous, "unsafe.sqlite");
const external = path.join(previous, "source.pdf");

function oldWorker(file: string, source?: string) {
  execFileSync(process.execPath, ["-e", `
    import { strict as assert } from "node:assert";
    import { openDatabase } from "./src/db";
    import { testStores } from "./test/fixtures/stores";
    import { defaultSettings } from "@podible/application/settings";
    import { manualBookSource, manualSourceHash } from "./src/library/importer";
    using db = openDatabase(process.env.FIXTURE);
    const repo = testStores(db);
    const source = process.env.SOURCE;
    if (source) {
      const libraryRoot = process.env.FIXTURE+".library";
      repo.settings.updateSettings(defaultSettings({libraryRoot}));
      const book = repo.catalog.createBook({title:"Upgrade",author:"Fixture"});
      await Bun.write(source,"%PDF-fixture");
      const local = await manualBookSource(source,"ebook");
      const localKey = crypto.randomUUID();
      const infoHash = manualSourceHash(book.id,"ebook",localKey,local);
      const release = repo.bookReleases.create({
        bookId:book.id,provider:"manual",title:"Verified",mediaType:"ebook",infoHash,
        url:source,status:"downloaded",reason:"manual",
      });
      repo.jobs.createJob({type:"import",bookId:book.id,releaseId:release.id,payload:{...local,localKey,infoHash}});
      repo.jobs.createJob({type:"tv_sync",idempotencyKey:"tv-native:123",nextRunAt:"2099-01-01T00:00:00.000Z"});
      repo.jobs.createJob({type:"chapter_analysis",bookId:book.id,payload:{manifestationId:1}});
      db.exec("UPDATE operations SET stage='transcribe',status='failed',failures=2,state_json=json_object('page',5) WHERE kind='chapter_analysis'");
    }
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[61]]);
    assert.equal(repo.jobs.getJob(1).type,"import");
    assert.equal(repo.jobs.getJob(1).status,"queued");
    assert.equal(repo.jobs.getJob(3).attempt_count,2);
    assert.deepEqual(repo.assets.listAssetsByBook(1),[]);
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
  `], {cwd:previous,env:{...process.env,FIXTURE:file,SOURCE:source ?? ""},stdio:"inherit"});
}

oldWorker(backup,external);
await copyFile(backup,unsafe);
{
  using db = new Database(unsafe);
  db.exec(`UPDATE jobs SET payload_json=json_set(payload_json,'$.localKey','wrong') WHERE type='import'`);
}
assert.throws(() => openDatabase(unsafe), /unfinished import/);
{
  using db = new Database(unsafe,{readonly:true});
  assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[61]]);
  assert.equal(db.query("SELECT count(*) FROM jobs").values()[0]?.[0],3);
}
// Always complete a real import, including on filesystems without reflinks.
const local = candidate+".library/source.pdf";
oldWorker(candidate,local);
const original = await lstat(local);
{
  using db = openDatabase(candidate);
  const repo = testStores(db);
  assert.equal(repo.jobs.getJob(1)?.type,"local_files");
  assert.equal(repo.jobs.getJob(3)?.attempt_count,2);
  assert.equal(repo.jobs.getJob(2)?.next_run_at,"2099-01-01T00:00:00.000Z");
  assert.deepEqual(db.query("SELECT stage,state_json FROM operations WHERE receipt=3").values(),[["transcribe",'{"page":5}']]);
  const tick = operationDispatcher({db,getSettings:()=>repo.settings.ensureSettings()});
  assert.equal(await tick(),true);
  assert.equal(repo.jobs.getJob(1)?.status,"succeeded");
}
{
  using db = openDatabase(candidate);
  const repo = testStores(db);
  const assets = repo.assets.listAssetsByBook(1);
  assert.equal(assets.length,1);
  const saved = repo.assets.getAssetFiles(assets[0]!.id)[0]!.path;
  assert.ok((await lstat(local)).isSymbolicLink());
  assert.equal(await realpath(local),saved);
  assert.equal((await lstat(saved)).ino,original.ino);
  assert.equal(await Bun.file(saved).text(),"%PDF-fixture");
  assert.equal(repo.jobs.schedule({type:"tv_sync",idempotencyKey:"tv-native:123"}).id,2);
  assert.equal(repo.jobs.getJob(3)?.status,"failed");
  assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
}
// Exercise the external source independently. Only a verified clone can
// be published, and the original remains available to the previous worker.
const outside = path.join(previous,"external.sqlite");
await copyFile(backup,outside);
const before = await lstat(external);
const unsupported = await forceReflink(external,external+".probe");
{
  using db = openDatabase(outside);
  const repo = testStores(db);
  const tick = operationDispatcher({db,getSettings:()=>repo.settings.ensureSettings()});
  if (unsupported) {
    await assert.rejects(tick(),{code:unsupported,message:/External import requires reflink support/});
    assert.notEqual(repo.jobs.getJob(1)?.status,"succeeded");
    assert.deepEqual(repo.assets.listAssetsByBook(1),[]);
  } else {
    assert.equal(await tick(),true);
    assert.equal(repo.jobs.getJob(1)?.status,"succeeded");
    const saved = repo.assets.getAssetFiles(repo.assets.listAssetsByBook(1)[0]!.id)[0]!.path;
    assert.notEqual((await lstat(saved)).ino,before.ino);
    assert.equal(await Bun.file(saved).text(),"%PDF-fixture");
  }
}
const after = await lstat(external);
assert.deepEqual([after.ino,after.mode,after.nlink,after.mtimeMs],[before.ino,before.mode,before.nlink,before.mtimeMs]);
assert.equal(await Bun.file(external).text(),"%PDF-fixture");
await copyFile(backup,rollback);
oldWorker(rollback);
console.log(unsupported ? "External import safely declined ("+unsupported+")." : "External reflink import passed.");
console.log("Revision 61 upgrade, verification failure rollback, restart and independent backup restore passed.");
