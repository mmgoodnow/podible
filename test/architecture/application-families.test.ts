import { expect, spyOn, test } from "bun:test";
import { createPodibleFetchHandler } from "../../src/http";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { albumCatalog, albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { orderedItem, withLibrary } from "./application-integration-host";
import { calls } from "./lifecycle-client";
import { readFamilies, denyUnavailable } from "./application-catalog";
import { rankFamilies, protectItems } from "./application-pressure";

test("A4.2 read verified items for all four families through product endpoints", async () => {
  await readFamilies();
}, 30_000);

test("A4.2 hide unverified items and reject album access in the ordinary build", async () => {
  await denyUnavailable();
}, 30_000);

test("A4.3 rank four families by observed usage and reclaim eligible bytes once", async () => {
  await rankFamilies();
}, 30_000);

test("A4.3 protect returning demand shared files and seeds without automatic reacquisition", async () => {
  await protectItems();
}, 30_000);

test("A4.1 drive four registered families from ingress and discovery through host dispatch", async () => {
  await withLibrary(async app=>{
    using ingress=spyOn(rpcInvoker,"invoke");
    const {items,ordered,episodes,show}=await app.request();
    expect(ingress.mock.calls.map(([name])=>name).sort()).toEqual([
      "items.request","items.request","library.create","movies.request","tv.request",
    ]);
    const {repo}=app.f;
    expect(app.sql("SELECT id FROM operations WHERE kind='acquisition' AND status='ready'")).toHaveLength(5);
    expect(repo.operations.get("acquisition:"+ordered.acquisitionId)?.status).toBe("ready");
    expect(app.sql("SELECT item_id FROM lifecycle_acquisition_items WHERE reserved=1 ORDER BY item_id").flat())
      .toEqual(items.map(i=>i.itemId).sort());
    await expect(app.rpc("indexerFeeds.sync",{},1)).rejects.toThrow("-32003");
    expect(app.sql("SELECT id FROM operations WHERE kind='indexer_feed_sync'")).toEqual([]);
    await app.finish(items);
    expect(calls(app.f.root).filter(c=>c.kind==="search").map(c=>c.subject).sort()).toEqual(["audio","audio","ebook","movie","tv"]);
    expect(app.sql("SELECT status FROM operations WHERE kind='acquisition'")).toEqual(items.map(()=>["done"]));
    expect(app.f.db.query("SELECT id FROM lifecycle_items WHERE id=? AND policy_key='default'").values(orderedItem)).toEqual([[orderedItem]]);
    expect(app.sql(`SELECT i.id FROM lifecycle_items i JOIN movie_target_keys m ON i.id='movie:'||m.id
      WHERE i.policy_key=m.policy_key UNION SELECT i.id FROM lifecycle_items i JOIN tv_target_keys t
      ON i.id LIKE 'tv:'||t.id||':%' WHERE i.policy_key=t.policy_key`).flat().sort()).toEqual(
      [items.find(i=>i.family==="movie")!.itemId,...episodes.map(id=>"tv:"+show.targetId+":"+id)].sort());
    const result=await app.rpc("items.reuse",{requestId:ordered.requestId});
    expect(result).toMatchObject({requestId:ordered.requestId,operationId:null});
    expect(app.count("accepted")).toBe(5);
  });
},30_000);

test("A4.1 reject absent duplicate and mismatched family bindings before effects", async () => {
  await using f=await fixture();
  const {db}=f;
  const server=(lifecycleReaders:typeof albumRegistration[])=>createPodibleFetchHandler(db,Date.now(),null,{lifecycleReaders});
  const changes=()=>db.query("SELECT total_changes()").values();
  const before=changes();
  const badCatalog={...albumRegistration.catalog!,entries:[{catalogId:albumRequest.catalogId,
    catalog:{...albumCatalog,work:"unrelated:work"}}]};
  for (const [lifecycleReaders,reason] of [
    [[{...albumRegistration,catalog:undefined}],/ambiguous lifecycle catalog/],
    [[albumRegistration,albumRegistration],/ambiguous lifecycle catalog/],
    [[{...albumRegistration,source:"tv"}],/Unsupported ordered storage source/],
    [[{...albumRegistration,source:undefined}],/Unsupported ordered storage source/],
    [[{...albumRegistration,format:"ebook"}],/ambiguous lifecycle catalog/],
    [[{...albumRegistration,catalog:badCatalog}],/ambiguous catalog work/],
    [[{...albumRegistration,format:"unrelated"}],/ambiguous catalog item/],
  ] as const) {
    expect(()=>server([...lifecycleReaders])).toThrow(reason);
    expect(()=>operationDispatcher({...f.context,lifecycleReaders:[...lifecycleReaders]})).toThrow(reason);
  }
  expect(changes()).toEqual(before);
  const handler=server([albumRegistration]);
  const token=rpcToken(f.repo,"reader");
  async function request(auth:string,params:object){
    const res=await handler(new Request("https://podible.invalid/rpc",{method:"POST",
      headers:{authorization:"Bearer "+auth,"content-type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method:"items.request",params})}));
    return await res.json() as {result?:{acquisitionId:string};error?:{code:number}};
  }
  expect((await request("invalid",albumRequest)).error?.code).toBe(-32001);
  for (const wrong of [{family:"absent"},{catalogId:"absent"}])
    expect((await request(token,{...albumRequest,...wrong})).error).toBeDefined();
  expect(db.query("SELECT id FROM lifecycle_requests").values()).toEqual([]);
  expect(db.query("SELECT id FROM operations").values()).toEqual([]);
  const {acquisitionId}=(await request(token,albumRequest)).result!;
  const run="acquisition:"+acquisitionId;
  const pending=f.repo.operations.get(run);
  expect(pending).toMatchObject({kind:"acquisition",status:"ready",stage:"run"});
  const committed=changes();
  expect(()=>operationDispatcher({...f.context})).toThrow("Unsupported");
  expect(changes()).toEqual(committed);
  expect(f.repo.operations.get(run)).toEqual(pending);
  expect(db.query("SELECT * FROM lifecycle_transfers").values()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_publications").values()).toEqual([]);
});
