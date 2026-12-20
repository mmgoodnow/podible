import { expect, test } from "bun:test";
import { mkdtemp, rm, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { drive, fulfill, prepared, RejectedRelease } from "@podible/engine/acquisition";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "@podible/application/settings";
import { bookImportStages } from "../../src/worker/imports";

for (const mismatch of ["key","infoHash",null] as const) {
  test("registration recovery checks the exact pending member before continuing: "+mismatch, async () => {
    const effects:string[] = [];
    const identity = {key:"second",infoHash:"hash"};
    const result = drive(fulfill(prepared({
      items:["recording"],assertActive() {},
      admission:{transaction:write=>write(),blocked:()=>false},
      discovery:{attempt:(position:number)=>position},
      checkpoints:{registration:{
        ...identity,position:1,read:(position:number)=>({position}),
        async reconcile() {
          effects.push("settle");
          return {...identity,...(mismatch && {[mismatch]:"other"}),proof:"bound" as const};
        },
      }},
      async select() { throw Error("Unexpected reselection"); },
      async attach(input:{position:number}) { effects.push("bind:"+input.position); return input; },
      async download(input) { return {ready:[input]}; },
      async inspect(input) { return input; },
      async claim(input) { return input; },
      async publish() { effects.push("publish"); return "done" as const; },
    })));
    if (mismatch) await expect(result).rejects.toThrow("Cannot reconcile pending registration");
    else await result;
    expect(effects).toEqual(mismatch ? ["settle"] : ["settle","bind:1","publish"]);
  });
}

test("a private book claim cannot publish a vanished object", async () => {
  const root = await mkdtemp(join(tmpdir(),"book-claim-"));
  using db = openDatabase(":memory:");
  try {
    const repo = new BooksRepo(db);
    const settings = defaultSettings({libraryRoot:join(root,"library")});
    const book = repo.catalog.createBook({title:"Edition",author:"Writer"});
    const release = repo.bookReleases.create({bookId:book.id,mediaType:"ebook",infoHash:"a".repeat(40),
      title:"Edition",provider:"fixture",url:"https://example.invalid/edition",status:"downloaded"});
    const basePath = join(root,"edition.pdf");
    await writeFile(basePath,"%PDF-1.4\n%");
    const job = repo.createJob({type:"import",bookId:book.id,releaseId:release.id,payload:{basePath}});
    const stages = bookImportStages({repo,getSettings:()=>settings,onLog(){}},job);
    const inspection = await stages.inspect({release,payload:{basePath}});
    if (inspection instanceof RejectedRelease) throw inspection;
    const claim = await stages.claim(inspection);
    if (claim === "done" || claim instanceof RejectedRelease || !claim.prepared) throw Error("Expected private inventory");
    expect(repo.assets.listAssetsByBook(book.id)).toEqual([]);
    expect(repo.bookReleases.get(release.id)?.status).toBe("downloaded");
    await unlink(claim.prepared.linkedFiles[0]!);
    await expect(stages.publish(claim)).rejects.toThrow();
    expect(repo.assets.listAssetsByBook(book.id)).toEqual([]);
    expect(repo.bookReleases.get(release.id)?.status).toBe("downloaded");
  } finally {
    await rm(root,{recursive:true,force:true});
  }
});
