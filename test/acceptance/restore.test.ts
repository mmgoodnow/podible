import { expect,test } from "bun:test";
import { $ } from "bun";
import { Database } from "bun:sqlite";
import { mkdtempDisposable, copyFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { prepareMultipart } from "../../scripts/prepare-multipart";

// The cutover image predates multipart staging. Exercise an actual pending
// version from the last build that recorded synthetic contributors.
test("convert the previous worker backup, restart and restore the old worker independently",async()=>{
  const commit = "3c88b8165874a458f60ec5a242cb3bc2c7412a77";
  await using scratch = await mkdtempDisposable(path.join(os.tmpdir(),"podible-parts-"));
  const dir = scratch.path;
  await $`git archive ${commit} src packages package.json bun.lock tsconfig.json | tar -x -C ${dir}`;
  await $`bun install --frozen-lockfile --ignore-scripts`.cwd(dir).quiet();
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
    });
    assert.deepEqual(store.versionSources(versionId,acquisitionId).map(s=>s.fileIds),[["z1","z2"],["a"]]);
    if (process.env.CREATE==="yes") db.exec("VACUUM INTO 'backup.sqlite'");
  `;
  await $`CREATE=yes FIXTURE=original.sqlite bun -e ${previous}`.cwd(dir);
  const candidate = path.join(dir,"candidate.sqlite");
  prepareMultipart(path.join(dir,"backup.sqlite"),candidate);
  {
    using first = openDatabase(candidate);
    expect(first.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(new BooksRepo(first).itemJobs.store.status("parent")).toBe("open");
  }
  using db = openDatabase(candidate);
  const { store, retirement } = new BooksRepo(db).itemJobs;
  expect(store.versionSources("version:parent","parent").map(s=>s.fileIds)).toEqual([["z1","z2"],["a"]]);
  store.activate("version:parent",["track"]);
  expect(store.reuseFiles(["track"]).get("track")).toHaveLength(3);
  store.withdraw("request",1);
  expect(retirement.candidates("album").map(t=>t.id)).toEqual(["transfer:a","transfer:z"]);
  await copyFile(path.join(dir,"backup.sqlite"),path.join(dir,"restore.sqlite"));
  await $`CREATE=no FIXTURE=restore.sqlite bun -e ${previous}`.cwd(dir);
  using original = new Database(path.join(dir,"backup.sqlite"),{readonly:true});
  using restored = new Database(path.join(dir,"restore.sqlite"),{readonly:true});
  expect(restored.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[34]]);
  for (const table of ["lifecycle_requests","lifecycle_acquisitions","lifecycle_files","lifecycle_version_transfers","operations"]) {
    const query = "SELECT * FROM "+table+" ORDER BY 1,2,3";
    expect(restored.query(query).values()).toEqual(original.query(query).values());
  }
},60_000);
