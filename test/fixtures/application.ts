import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";

const pins = {
  61:"92caa59b8fd4ec79366c7abf2fce1bce415b5123",
  38:"f005bc1ccb597a6c803dd890af297bed6008501f",
  56:"618077a0b1dcb3d599fe988fef89eddb3fad279f",
  bookIntent:"3d57d72609c2b3edc315b1e34ed1714c169ddf24",
};
let pristine: Buffer;
const archives = new Map<keyof typeof pins,string>();

// One isolated install per worker per suite. Only closed disposable databases
// cross the process boundary, never application code or workspace dependencies.
export function archivedWorker(build: keyof typeof pins) {
  const cached = archives.get(build);
  if (cached) return cached;
  const cwd = mkdtempSync(path.join(os.tmpdir(),"podible-worker-"+build+"-"));
  process.once("exit",()=>rmSync(cwd,{recursive:true,force:true}));
  const input = execFileSync("git",["archive",pins[build],"src","packages","test/fixtures",
    "test/integration/lifecycle-provenance.test.ts","package.json","bun.lock","tsconfig.json"],
    {cwd:path.resolve(import.meta.dir,"../.."),maxBuffer:32<<20});
  execFileSync("tar",["-x"],{cwd,input});
  execFileSync(process.execPath,["install","--frozen-lockfile","--ignore-scripts",...(process.env.BUN_CONFIG_OFFLINE ? ["--offline"] : [])],{cwd});
  archives.set(build,cwd);
  return cwd;
}

export function bridge(file:string) {
  const script = `
    import { openDatabase } from "./src/db";
    import { strict as assert } from "node:assert";
    assert.ok(await Bun.file(process.env.FIXTURE).exists());
    using db = openDatabase(process.env.FIXTURE);
    assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(),[[56]]);
    assert.deepEqual(db.query("PRAGMA foreign_key_check").all(),[]);
  `;
  // The later revision-56 build converted book intent without changing the schema.
  for (const build of [56,"bookIntent"] as const) {
    execFileSync(process.execPath,["-e",script],{cwd:archivedWorker(build),
      env:{...process.env,FIXTURE:path.resolve(file)},stdio:"pipe"});
  }
}

export function historicalDatabase(file:string) {
  execFileSync(process.execPath,["-e",'import {openDatabase} from "./src/db"; openDatabase(process.env.FIXTURE).close()'],
    {cwd:archivedWorker(38),env:{...process.env,FIXTURE:path.resolve(file)}});
}

export function historicalFixture() {
  const file = path.join(archivedWorker(38),crypto.randomUUID()+".sqlite");
  historicalDatabase(file);
  return file;
}

export function previousBook(file:string, scenario:"withdraw"|"pending"|"specific") {
  const cwd = archivedWorker(38);
  const script = `
      import {openDatabase} from "./src/db";
      import {BooksRepo} from "./src/repo";
      import {triggerAutoAcquire} from "./src/library/service";
      import {strict as assert} from "node:assert";
      using db = openDatabase(process.env.FIXTURE);
      const repo = new BooksRepo(db);
      const reader = repo.identity.upsertUser({provider:"local",providerUserId:"reader",username:"reader"});
      const {id} = repo.catalog.createBook({title:"Atlas",author:"A",addedByUserId:reader.id});
      if (process.env.SCENARIO === "withdraw") {
        const [{requestId}] = repo.catalog.claims(repo.catalog.getBook(id));
        assert.equal(repo.catalog.withdrawRequest(id,reader.id),true);
        console.log(JSON.stringify({id,reader,requestId}));
      } else if (process.env.SCENARIO === "pending") {
        const search = triggerAutoAcquire(repo,id,["ebook"]);
        const run = repo.getJobExecution(search).run_id;
        const claim = repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000});
        repo.operations.checkpoint(claim,{v:1,book:id,ebook:{adding:{key:"pending"}}},"select");
        repo.operations.advance(claim,() => ({to:"retry",reason:"lost reply",limit:1,at:Date.now()}));
        const audio = triggerAutoAcquire(repo,id,["audio"]);
        console.log(JSON.stringify({id,search,run,audio}));
      } else {
        const cancelled = triggerAutoAcquire(repo,id,["audio"]);
        repo.markJobCancelled(cancelled);
        const specific = repo.createJob({type:"acquire",bookId:id,payload:{bookId:id,media:["audio"],audioEdition:"narrated"}});
        const ebook = triggerAutoAcquire(repo,id,["ebook"]);
        console.log(JSON.stringify({id,cancelled,specific,ebook}));
      }
    `;
  return JSON.parse(execFileSync(process.execPath,["-e",script],{
      cwd,encoding:"utf8",env:{...process.env,FIXTURE:file,SCENARIO:scenario},
  }));
}

export function application(file:string, layout:"fresh"|"converted") {
  if (layout==="converted") {
    if (!pristine) {
      // The supported upgrade source is a clean installation of the
      // immediately preceding worker. Older bridge rehearsals are separate.
      const cwd = archivedWorker(61);
      const backup = path.join(cwd,"fixture.sqlite");
      execFileSync(process.execPath, ["-e", `
        import { strict as assert } from "node:assert";
        import { openDatabase } from "./src/db";
        using db = openDatabase(process.env.FIXTURE);
        assert.deepEqual(db.query("SELECT revision FROM lifecycle_installation").values(), [[61]]);
        assert.deepEqual(db.query("PRAGMA foreign_key_check").values(), []);
      `], {cwd,env:{...process.env,FIXTURE:backup}});
      pristine = readFileSync(backup);
    }
    writeFileSync(file,pristine,{flag:"wx"});
  }
  return openDatabase(file);
}
