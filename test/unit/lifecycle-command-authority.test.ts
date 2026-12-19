import { expect, test } from "bun:test";
import { AttemptStore, DemandStore, InventoryStore, VersionStore } from "@podible/lifecycle/store";
import { openDatabase } from "../../src/db";

const items = ["a","b"].map(id => ({id,format:"track",policyKey:"original"}));
const work = {family:"album",workId:"album",items,source:"direct",userId:1,mode:"exact"} as const;

test("an exact retry cannot reinterpret an item under another policy", () => {
  using db = openDatabase(":memory:");
  const demand = new DemandStore(db);
  const receipt = demand.submit(work,"now");
  expect(() => demand.submit({...work,items:items.map(item => ({...item,policyKey:"other"}))},"later"))
    .toThrow("Item identity conflict");
  expect(demand.submit(work,"later")).toEqual(receipt);
});

test("other demand cannot authorize an upgrade after its approver withdraws", () => {
  using db = openDatabase(":memory:");
  const demand = new DemandStore(db);
  const {requestId,itemIds} = demand.submit(work,"now");
  demand.submit({...work,userId:2},"now");
  const attempts = new AttemptStore(db);
  db.transaction(() => {
    for (const reason of ["initial","upgrade"]) {
      attempts.start({id:reason,reason,requiredRequest:requestId,createdAt:"now",itemIds:[]});
      attempts.saveDecision(reason,"{}",itemIds);
    }
    demand.withdraw(requestId,1,"later");
    expect(attempts.scope("initial").filter(m => m.wanted).map(m => m.id)).toEqual(itemIds);
    expect(attempts.scope("upgrade").filter(m => m.wanted)).toEqual([]);
  })();
});

test("a replay cannot exchange staged members of the same version", () => {
  using db = openDatabase(":memory:");
  new DemandStore(db).submit(work,"now");
  db.transaction(() => {
    const versions = new VersionStore(db);
    new InventoryStore(db).claim({id:"disc",path:"/disc",sizeBytes:10});
    versions.record({id:"mix",acquisitionId:null,createdAt:"now",
      items:items.map(({id}) => ({itemId:id,files:[{id:"disc",sequence:0}]}))});
    versions.ensureScope("group");
    versions.begin("group",0,"now","mix",["a"]);
    expect(() => versions.begin("group",0,"later","mix",["b"])).toThrow("coverage");
    expect(VersionStore.batch(db,"group","mix")?.items).toEqual(["a"]);
  })();
});
