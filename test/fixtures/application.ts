import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";

export const baseline = "f005bc1ccb597a6c803dd890af297bed6008501f";
let pristine: Buffer;

// Boot the actual previous application once. Only the closed SQLite file
// crosses the process boundary, never code or dependencies.
export function withPreviousWorker<T>(run:(cwd:string)=>T) {
  const cwd = mkdtempSync(path.join(os.tmpdir(),"podible-previous-"));
  try {
    const input = execFileSync("git",["archive",baseline,"src","packages","test/fixtures/jobs.ts","test/integration/lifecycle-provenance.test.ts","package.json","bun.lock","tsconfig.json"],
      {cwd:path.resolve(import.meta.dir,"../.."),maxBuffer:32<<20});
    execFileSync("tar",["-x"],{cwd,input});
    execFileSync(process.execPath,["install","--frozen-lockfile","--ignore-scripts"],{cwd});
    return run(cwd);
  } finally {
    rmSync(cwd,{recursive:true,force:true});
  }
}

export function previousBook(file:string, scenario:"withdraw"|"pending"|"specific") {
  return withPreviousWorker(cwd => {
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
  });
}

export function application(file:string, layout:"fresh"|"converted") {
  if (layout==="converted") {
    pristine ??= withPreviousWorker(cwd => {
      execFileSync(process.execPath,["-e",'import {openDatabase} from "./src/db"; openDatabase("fixture.sqlite").close()'],{cwd});
      return readFileSync(path.join(cwd,"fixture.sqlite"));
    });
    writeFileSync(file,pristine,{flag:"wx"});
  }
  return openDatabase(file);
}
