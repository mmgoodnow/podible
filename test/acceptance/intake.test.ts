import { test,expect } from "bun:test";
import { copyFile,link,mkdir,writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fixture,addEdition,clientId } from "../fixtures/pressure";
import { fixture as addSeason } from "../fixtures/whole-season";
import { createAdminWebRouter } from "../../src/rpc/admin-web-router";
import { executeMethod } from "../../src/rpc/framework";
import type { RpcContext } from "../../src/rpc/shared";
import { maintenanceCandidate } from "@podible/lifecycle/retirement";

test("import links existing library files and cross-seeds, protects uncertain seeds and keeps confirmations across restart",async()=>{
  await using f=await fixture();
  const movie=await f.add(1);
  const book=await addEdition(f);
  await using season=await addSeason({},f);
  const directory=join(f.root,"legacy");
  await mkdir(directory);
  await link(book.file,join(directory,"book.epub"));
  await link(season.files[0]!.canonical,join(directory,"one.mkv"));
  const torrents:{hashString:string;name:string;downloadDir:string;files:unknown[]}[]=[];
  for (const i of [1,2,3]) {
    const name="copy"+i+".mkv";
    await (i===3 ? copyFile : link)(movie.canonical,join(f.root,name));
    torrents.push({name,hashString:String(i).repeat(40),downloadDir:f.root,files:[{name,length:5000,bytesCompleted:5000}]});
  }
  const routes=createAdminWebRouter({inventoryConnection:{clientId,
    async listHashes(){return {torrents};},
    async get(ids,fields){
      expect(ids).toEqual(torrents.map(t=>t.hashString));
      expect(fields).toEqual(["hashString","name","downloadDir","files"]);
      return {torrents};
    }}}).routes;
  const ctx=():RpcContext=>({repo:f.repo,startTime:Date.now(),request:new Request("https://library.invalid/rpc"),
    session:{user_id:f.user.id,is_admin:1} as RpcContext["session"]});
  const scan=()=>executeMethod(routes.importInventory,ctx(),{directory,transmission:true});
  const review=()=>executeMethod(routes.importReview,ctx(),{query:"owned"});
  const before=()=>f.db.query("SELECT id FROM jobs ORDER BY id").values();
  const jobs=before();
  const usage=f.repo.itemJobs.store.usage(book.item,book.version);
  expect(await scan()).toMatchObject({files:5,transfers:3,unresolved:1});
  const result=await review();
  expect(JSON.stringify(result)).not.toContain(f.root);
  expect(result.review[0]!.label).toContain("copy3");
  expect(f.db.query("SELECT count(DISTINCT transfer_id) FROM lifecycle_seed_files WHERE file_id=?")
    .values("managed:"+movie.fileId)).toEqual([[2]]);
  for(const t of torrents) expect(maintenanceCandidate(f.db,{clientId,infoHash:t.hashString})).toBeNull();
  const {id,evidence}=result.review[0]!;
  const item=result.items[0]!.id;
  const confirm=()=>executeMethod(routes.confirmImport,ctx(),{id,evidence,item});
  expect((await confirm()).unresolved).toBe(0);
  await f.reopen();
  expect(await scan()).toMatchObject({files:5,transfers:3,unresolved:0});
  expect(before()).toEqual(jobs);
  expect(f.repo.itemJobs.store.usage(book.item,book.version)).toEqual(usage);
  expect(await Bun.file(book.link).exists()).toBe(true);
  expect(f.repo.retention.journal.selection(book.item)?.version).toBe(book.version);
  expect(await Bun.file(movie.canonical).exists()).toBe(true);
  await writeFile(join(f.root,"copy3.mkv"),Buffer.alloc(5000,2));
  const changed=(await scan()).review[0]!;
  expect(changed.evidence).not.toBe(evidence);
  await writeFile(join(f.root,"copy3.mkv"),Buffer.alloc(5000,3));
  await expect(executeMethod(routes.confirmImport,ctx(),{id,evidence:changed.evidence,item})).rejects.toThrow();
  await expect(confirm()).rejects.toThrow();
  expect(f.db.query("PRAGMA foreign_key_check").values()).toEqual([]);
});
