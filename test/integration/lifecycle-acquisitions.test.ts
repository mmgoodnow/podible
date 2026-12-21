import { expect, test } from "bun:test";
import { AttemptStore, InventoryStore, LifecycleStore } from "@podible/lifecycle/store";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { bookInventory } from "../fixtures/current-inventory";

function source(acquisitionId:string, key:string, id:number) {
  return {acquisitionId, release:{id:"offer:"+key,provider:"index",externalId:key},
    transfer:{id:"torrent:"+id,clientId:"client",nativeId:String(id)}};
}

test("book attempts preserve distinct releases, format, and orphaned transfer history", () => {
  using db = bookInventory();
  const repo = testStores(db);
  for (const [mediaType,status,hash] of [["audio","imported","a"],["ebook","failed","b"],["audio","snatched","c"]] as const)
    repo.bookReleases.create({bookId:7,mediaType,status,provider:"index",title:"Atlas",url:"fixture",
      providerGuid:hash==="c" ? null : hash,infoHash:hash.repeat(40)});
  db.transaction(() => {
    const inventory = new InventoryStore(db);
    inventory.register({id:"torrent:4",clientId:"client",nativeId:"aa"});
    inventory.attach("book:1","torrent:4","now");
    inventory.pair("book:1","torrent:4","book:1");
    inventory.register({id:"torrent:5",clientId:"old",nativeId:"cc"});
  })();
  const edition = repo.assets.addManifestation({bookId:7,kind:"audio"});
  for (const i of [0,1,2]) repo.assets.addAsset({bookId:7,manifestationId:edition.id,sequenceInManifestation:i,
    sourceReleaseId:1,kind:"single",mime:"audio/mpeg",totalSize:10,
    files:[{path:i+".mp3",size:10,start:0,end:10,durationMs:50}]});
  db.transaction(() => new InventoryStore(db).source("book:"+edition.id,"book:1","torrent:4","book:1"))();
  expect(repo.assets.editions(7).audio?.manifestation.id).toBe(edition.id);
  expect(db.query("SELECT id,status,finished_at IS NULL FROM lifecycle_acquisitions ORDER BY id").values())
    .toEqual([["book:1","finished",0],["book:2","finished",0],["book:3","open",1]]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_items ORDER BY acquisition_id").values())
    .toEqual([["book:1","audio:7",1],["book:2","ebook:7",1],["book:3","audio:7",1]]);
  expect(db.query("SELECT * FROM lifecycle_releases ORDER BY id").all())
    .toEqual([{id:"book:1",provider:"index",external_id:"a"},{id:"book:2",provider:"index",external_id:"b"},
      {id:"book:3",provider:"index",external_id:null}]);
  expect(db.query("SELECT id,client_id,native_id,consumer_manifest FROM lifecycle_transfers ORDER BY id").values())
    .toEqual([["torrent:4","client","aa",'["book:1"]'],["torrent:5","old","cc","[]"]]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_transfers").values()).toEqual([["book:1","torrent:4"]]);
  expect(db.query("SELECT * FROM lifecycle_transfer_files ORDER BY file_id").values())
    .toEqual([["torrent:4","asset:1"],["torrent:4","asset:2"],["torrent:4","asset:3"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

const file = {id:"managed:f",path:"video.mkv",sizeBytes:10};

test("movie attempts share offers without assigning every attempted torrent to the imported file", () => {
  using db = openDatabase(":memory:");
  const store = new LifecycleStore(db);
  const itemId = "movie:4";
  store.request({id:"movie:1",family:"movies",workId:"movie:1",userId:1,items:[{id:itemId,format:"movie",policyKey:"hd"}]});
  store.begin({id:"movie:1",reason:"initial",itemIds:[itemId]});
  store.attach(source("movie:1","old",1));
  store.attach(source("movie:1","key",2));
  store.stage({acquisitionId:"movie:1",transferId:"torrent:2",releaseId:"offer:key",versionId:"movie:1",items:[{itemId,files:[file]}]});
  store.activate("movie:1",[itemId]);
  store.begin({id:"movie:2",reason:"upgrade",itemIds:[itemId]});
  store.attach(source("movie:2","old",1));
  store.withdraw("movie:1",1);
  db.transaction(() => new AttemptStore(db).finish("movie:2","now","cancelled"))();
  expect(db.query("SELECT id,reason,status FROM lifecycle_acquisitions ORDER BY id").values())
    .toEqual([["movie:1","initial","finished"],["movie:2","upgrade","cancelled"]]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_releases ORDER BY 1,2").values())
    .toEqual([["movie:1","offer:key"],["movie:1","offer:old"],["movie:2","offer:old"]]);
  expect(db.query("SELECT * FROM lifecycle_transfer_files").values()).toEqual([["torrent:2","managed:f"]]);
  db.transaction(() => {
    const inventory = new InventoryStore(db);
    inventory.register(source("tv:1","seed",3).transfer);
    inventory.importSeed("torrent:3",file.id);
  })();
  expect(db.query("SELECT * FROM lifecycle_transfer_files ORDER BY transfer_id").values())
    .toEqual([["torrent:2","managed:f"],["torrent:3","managed:f"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("TV publishes only scoped episodes and proven files, not request-wide or single-attempt guesses", () => {
  using db = openDatabase(":memory:");
  const store = new LifecycleStore(db);
  const items = [1,2,3].map(n => ({id:"tv:4:"+n,format:"tv",policyKey:"hd"}));
  store.request({id:"tv:1",family:"tv",workId:"tv:1",userId:1,items});
  const itemIds = ["tv:4:1","tv:4:2"];
  store.begin({id:"tv:1",reason:"initial",itemIds});
  store.attach(source("tv:1","old",1));
  store.attach(source("tv:1","key",2));
  const stage = (ids:string[]) => store.stage({acquisitionId:"tv:1",transferId:"torrent:2",releaseId:"offer:key",
    versionId:"tv:1",items:ids.map(itemId=>({itemId,files:[file]}))});
  expect(() => stage(items.map(i=>i.id))).toThrow(/coverage/);
  stage(itemIds);
  store.activate("tv:1",itemIds);
  expect(store.item("tv:4:3").active).toBeNull();
  expect(db.query("SELECT * FROM lifecycle_acquisition_items ORDER BY 1,2").values())
    .toEqual([["tv:1","tv:4:1",1],["tv:1","tv:4:2",1]]);
  expect(db.query("SELECT provider FROM lifecycle_releases WHERE id='offer:key'").values()).toEqual([["index"]]);
  expect(db.query("SELECT * FROM lifecycle_transfer_files").values()).toEqual([["torrent:2","managed:f"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
