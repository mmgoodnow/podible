import { prepareRevision56 } from "../../scripts/prepare-revision-56";
import { expect,test } from "bun:test";
import { $ } from "bun";
import { Database } from "bun:sqlite";
import { copyFile } from "node:fs/promises";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { archivedWorker, bridge } from "../fixtures/application";

// Recover a pending multipart publication from the Cyprus build.
test("convert the previous worker backup, restart and restore the old worker independently",async()=>{
  const dir = archivedWorker(38);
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
      const run = repo.getJobExecution(writer).run_id;
      const claim = repo.operations.claim("item_lifecycle",{id:run,concurrency:1,leaseMs:60000});
      assert.ok(claim);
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
      // The old writer must drain before backup. The staged publication
      // still belongs to the open acquisition and must survive the switch.
      repo.operations.advance(claim,()=>({to:"done"}));
      assert.equal(repo.operations.get(run).status,"done");
      assert.equal(store.status(acquisitionId),"open");
    });
    assert.deepEqual(store.versionSources(versionId,acquisitionId).map(s=>s.fileIds),[["z1","z2"],["a"]]);
    if (process.env.CREATE==="yes") db.exec("VACUUM INTO 'backup.sqlite'");
  `;
  await $`CREATE=yes FIXTURE=original.sqlite bun -e ${previous}`.cwd(dir);
  const candidate = path.join(dir,"candidate.sqlite");
  await copyFile(path.join(dir,"backup.sqlite"),candidate);
  bridge(candidate);
  {
    using copy=new Database(candidate,{readwrite:true,create:false});
    expect(copy.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[56]]);
    prepareRevision56(copy);
  }
  {
    using first = openDatabase(candidate);
    expect(first.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(testStores(first).itemJobs.store.status("parent")).toBe("open");
  }
  using db = openDatabase(candidate);
  const { store, retirement } = testStores(db).itemJobs;
  expect(store.versionSources("version:parent","parent").map(s=>s.fileIds)).toEqual([["z1","z2"],["a"]]);
  store.activate("version:parent",["track"]);
  expect(store.reuseFiles(["track"]).get("track")).toHaveLength(3);
  store.withdraw("request",1);
  expect(retirement.candidates("album").map(t=>t.id)).toEqual(["transfer:a","transfer:z"]);
  await copyFile(path.join(dir,"backup.sqlite"),path.join(dir,"restore.sqlite"));
  await $`CREATE=no FIXTURE=restore.sqlite bun -e ${previous}`.cwd(dir);
  using original = new Database(path.join(dir,"backup.sqlite"),{readonly:true});
  using restored = new Database(path.join(dir,"restore.sqlite"),{readonly:true});
  expect(restored.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[38]]);
  for (const table of ["lifecycle_requests","lifecycle_acquisitions","lifecycle_files","lifecycle_version_transfers","operations"]) {
    const query = "SELECT * FROM "+table+" ORDER BY 1,2,3";
    expect(restored.query(query).values()).toEqual(original.query(query).values());
  }
},60_000);
