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
