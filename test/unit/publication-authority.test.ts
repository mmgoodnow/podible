import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { installLifecycle } from "@podible/lifecycle/schema";
import { DemandStore, InventoryStore, recordImports, VersionStore } from "@podible/lifecycle/store";

test("stale deselection and cleanup of another batch preserve the incumbent and fenced replacement", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  installLifecycle(db);
  db.transaction(() => {
    const versions = new VersionStore(db);
    const demand = new DemandStore(db);
    const at = new Date().toISOString();
    for (const id of ["a","b"]) demand.request({id,workId:id,userId:null,source:"test",family:"test",
      items:[{id,format:"track",policyKey:"default"}]},at);
    new InventoryStore(db).claim({id:"f",path:"/f",sizeBytes:1});
    const item = (itemId:string) => ({itemId,files:[{id:"f",sequence:0}]});
    versions.record({id:"old",acquisitionId:null,createdAt:at,items:[item("a")]});
    versions.record({id:"new",acquisitionId:null,createdAt:at,items:[item("a"),item("b")]});
    versions.publish("a","old");
    versions.ensureScope("group");
    versions.begin("group",0,at,"new",["a"]);
    versions.clear("other","new");
    expect(versions.unpublish("a","new").changes).toBe(0);
    expect(() => versions.removeWork("a")).toThrow("shared with another work");
    expect(db.query("SELECT version_id,status FROM lifecycle_publications ORDER BY status").values())
      .toEqual([["old","active"],["new","staged"]]);
  })();
});

test("promotion requires exact verification and the incumbent pinned before I/O", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  installLifecycle(db);
  const at = new Date().toISOString();
  const fence = {scope:"group",revision:0};
  const wanted = ["a","b"];
  db.transaction(() => {
    const store = new VersionStore(db);
    new DemandStore(db).request({id:"request",workId:"work",userId:null,source:"test",family:"test",
      items:wanted.map(id=>({id,format:"part",policyKey:"default"}))},at);
    const items = wanted.map(itemId=>{
      new InventoryStore(db).claim({id:itemId,path:"/"+itemId,sizeBytes:1});
      return {itemId,files:[{id:itemId,sequence:0}]};
    });
    for (const id of ["old","candidate","other"]) store.record({id,items,acquisitionId:null,createdAt:at});
    for (const item of wanted) store.publish(item,"old");
    store.ensureScope(fence.scope);
    store.begin(fence.scope,0,at,"candidate",wanted);
  })();
  const commit = (verified:string[]) => db.transaction(() => new VersionStore(db).promote({
    version:"candidate",fence,wanted,verified,quality:"replacement",
  }))();
  for (const invalid of [[],["a"],["a","a"],["a","b","b"],["a","c"]])
    expect(()=>commit(invalid)).toThrow("coverage");
  expect(()=>commit(undefined as never)).toThrow("Missing publisher verification");
  db.run("UPDATE lifecycle_files SET path='/moved' WHERE id='a'");
  expect(()=>commit(wanted)).toThrow("Selection changed");
  db.run("UPDATE lifecycle_files SET path='/a' WHERE id='a'");
  db.transaction(()=>{
    const store = new VersionStore(db);
    store.publish("b","other");
    store.begin(fence.scope,0,at,"candidate",wanted);
  })();
  expect(()=>commit(["a","b"])).toThrow("Selection changed");
  expect(db.query("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values())
    .toEqual([["a","old"],["b","other"]]);
  expect(VersionStore.batch(db,fence.scope,"candidate")?.items.sort()).toEqual(wanted);
  expect(db.query("SELECT revision FROM lifecycle_publication_scopes WHERE id=?").values(fence.scope)).toEqual([[0]]);
});

test("cleanup restores only complete items into a vacant, unchanged publication scope", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  installLifecycle(db);
  db.transaction(() => {
    const versions = new VersionStore(db);
    const at = new Date().toISOString();
    const ids = ["first","second"];
    new DemandStore(db).request({id:"r",workId:"w",userId:null,source:"test",family:"test",
      items:ids.map(id => ({id,format:"part",policyKey:"default"}))},at);
    for (const id of ["a","b","c"]) new InventoryStore(db).claim({id,path:"/"+id,sizeBytes:1});
    const items = ids.map((itemId,i) => ({itemId,files:(i ? ["c"] : ["a","b"]).map((id,sequence) => ({id,sequence}))}));
    versions.record({id:"old",acquisitionId:null,createdAt:at,items});
    versions.record({id:"new",acquisitionId:null,createdAt:at,items});
    const rows = ids.map(item => ({item,version:"old"}));
    const fence = {scope:"work",revision:0};
    versions.ensureScope(fence.scope);
    versions.begin(fence.scope,0,at,"new",["first"]);
    expect(versions.restore([rows[1]!],["c"],fence).size).toBe(0);
    versions.clear(fence.scope,"new");
    expect(versions.restore(rows,["a","c"],fence)).toEqual(new Set(["second"]));
    expect(versions.restore([rows[0]!],["a","b"],fence).size).toBe(0);
    versions.publish("first","new");
    expect(versions.restore(rows,["a","b","c"]).size).toBe(0);
    expect(db.query("SELECT item_id,version_id FROM lifecycle_publications ORDER BY item_id").values())
      .toEqual([["first","new"],["second","old"]]);
  })();
});

test("import replay creates one uncontrolled seed and skips a managed client identity", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  installLifecycle(db);
  db.transaction(() => {
    new InventoryStore(db).register({id:"owned",clientId:"client",nativeId:"known"});
    const rows = ["known","other"].map(infoHash => ({path:"/"+infoHash,label:infoHash,size:1,
      identity:null,client:{clientId:"client",infoHash}}));
    recordImports(db,rows,new Map());
    recordImports(db,rows,new Map());
    expect(db.query<{native_id:string;consumer_manifest:string|null},[]>(
      "SELECT native_id,consumer_manifest FROM lifecycle_transfers ORDER BY native_id").all())
      .toEqual([{native_id:"known",consumer_manifest:"[]"},{native_id:"other",consumer_manifest:null}]);
    expect(db.query<{label:string;acquisition_id:string|null},[]>(`SELECT i.label,s.acquisition_id FROM lifecycle_seed_files s
      JOIN lifecycle_imports i USING(transfer_id,file_id)`).all()).toEqual([{label:"other",acquisition_id:null}]);
  })();
});
