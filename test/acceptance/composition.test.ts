import { expect, test } from "bun:test";
import { join } from "node:path";
import { readFile, writeFile } from "node:fs/promises";
import { LifecycleStore } from "@podible/lifecycle/store";
import { BackgroundWorker } from "../../src/runtime/background-worker";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { albumCatalog, albumOffers, albumRequest } from "../fixtures/album-family/lifecycle";
import { scenario } from "../architecture/lifecycle-library";
import type { Offering } from "../architecture/lifecycle-client";

test("HTTP and the background worker hold an incomplete recording then publish its files once in catalog order", async () => {
  await using f = await fixture();
  const app = await scenario(f,"composition",true);
  await app.tones(2);
  const recordings: Offering[] = albumOffers.map((offer,i) => ({...offer,media:"audio",file:"part"+(i+1)+".m4b"}));
  // Receive the last track first. Its file must end up last even after a restart.
  await app.present([recordings[1]!]);
  const worker = new BackgroundWorker({databasePath:join(f.root,"app.sqlite"),
    entrypoint:new URL("../fixtures/ordered-worker.ts",import.meta.url)});
  const server = Bun.serve({hostname:"127.0.0.1",port:0,fetch:app.serve});
  const token = rpcToken(f.repo,f.user.id);
  async function until(check:()=>boolean) {
    const deadline = Date.now()+12000;
    while (!check()) {
      if (Date.now()>deadline) throw Error("Background worker timed out "+JSON.stringify(app.turns().slice(-8)));
      await Bun.sleep(20);
    }
  }
  try {
    const first = await worker.start();
    const response = await fetch(new URL("/rpc",server.url),{
      method:"POST",headers:{authorization:"Bearer "+token,"content-type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method:"items.request",params:albumRequest}),
    });
    expect(response.ok).toBe(true);
    const reply = await response.json();
    expect(reply).toMatchObject({result:{acquisitionId:expect.any(String)}});
    await until(()=>app.count("accepted")===1 && app.sql(
      "SELECT id FROM operations WHERE kind='acquisition' AND lease IS NULL").length===1);
    expect(app.active()).toEqual([]);
    expect(app.notices()).toBe(0);
    await app.present([recordings[0]!,{...recordings[1]!,visible:false}]);
    await writeFile(join(f.root,"next-search"),"");
    expect((await worker.restart()).threadId).not.toBe(first.threadId);
    const item = albumCatalog.items[0]!.id;
    await until(()=>app.active().length>0);
    expect(app.active()).toEqual([item]);
    const files = new LifecycleStore(f.db).reuseFiles([item]).get(item)!;
    expect(files).toHaveLength(2);
    for (const [i, file] of files.entries())
      expect(await readFile(file.path)).toEqual(await readFile(join(f.root,recordings[i]!.file)));
    expect(app.count("accepted")).toBe(2);
    expect(app.sql("SELECT count(*) FROM lifecycle_files")).toEqual([[2]]);
    expect((await app.rpc("library.list",{family:albumRequest.family})).catalog)
      .toMatchObject([{itemId:item,title:"Sunburst",ready:true}]);
  } finally {
    await server.stop(true);
    await worker.stop();
  }
},35000);
