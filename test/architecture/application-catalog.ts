import { expect, spyOn } from "bun:test";
import { createPodibleFetchHandler } from "../../src/http";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { albumCatalog, albumRequest } from "../fixtures/album-family/lifecycle";
import { rpcToken } from "../fixtures/rpc";
import { families, orderedItem, withLibrary } from "./application-integration-host";

const {family}=albumRequest;
const detail={family,workId:albumCatalog.work};

export async function readFamilies() {
  await withLibrary(async app=>{
    const {items,book,filmRequest,ordered}=await app.request();
    await app.finish(items);
    const {requestId,acquisitionId}=await app.rpc("items.request",albumRequest,1);
    expect(acquisitionId).toBeNull();
    expect(requestId).not.toBe(ordered.requestId);
    const page=await app.rpc("library.list",{});
    expect(page).toMatchObject({items:[{id:book.id,title:book.title,audioStatus:"imported",ebookStatus:"imported"}]});
    expect((await app.rpc("library.bootstrap",{})).library).toEqual(page);
    expect(await app.rpc("library.get",{bookId:book.id},1)).toMatchObject({
      requestedByMe:false,book:{addedByUserId:null,addedByUser:null},
    });
    expect(await app.rpc("requests.list",{})).toMatchObject({requests:[{id:filmRequest.id,available:true}]});
    expect(await app.rpc("requests.list",{},1)).toEqual({requests:[]});
    using reads=spyOn(rpcInvoker,"invoke");
    for (const key of families) {
      const params={family:key};
      const {catalog}=await app.rpc("library.list",params);
      const ids=items.filter(i=>i.family===key).map(i=>i.itemId);
      expect(catalog).toMatchObject(ids.map(itemId=>({itemId,ready:true,requestedByMe:true,files:[expect.any(Number)]})));
      for (const row of catalog) {
        expect(await app.rpc("library.get",{...params,workId:row.workId,itemId:row.itemId})).toEqual({...params,catalog:[row]});
        expect((await app.rpc("requests.list",params)).catalog).toContainEqual(row);
      }
      const mine=key===family;
      expect(await app.rpc("library.list",params,1)).toMatchObject({catalog:catalog.map((row:object)=>({
        ...row,requestedByMe:mine,requestIds:mine?[requestId]:[],
      }))});
      const other=await app.rpc("requests.list",params,1);
      expect(other.catalog).toHaveLength(mine?1:0);
      if (mine) expect(other.catalog[0]).toMatchObject({itemId:orderedItem,requestIds:[requestId],title:"Sunburst"});
    }
    for (const [,,grants] of reads.mock.calls) expect(Object.keys(grants as object)).toEqual(["catalog"]);
    expect(app.count("accepted")).toBe(items.length);
  });
}

export async function denyUnavailable() {
  await withLibrary(async app=>{
    const {items,book,ordered}=await app.request();
    await app.finish(items);
    const {db,repo}=app.f;
    await expect(app.rpc("library.get",{...detail,itemId:detail.workId+":unknown"})).rejects.toThrow("not_found");
    await expect(app.rpc("library.get",{...detail,bookId:book.id})).rejects.toThrow("-32602");
    await expect(app.rpc("requests.list",{family,userId:app.f.user.id})).rejects.toThrow("-32602");
    await expect(app.rpc("library.list",{family:"unknown"})).rejects.toThrow("not_found");
    const {acquisitionId}=await app.rpc("items.upgrade",{requestId:ordered.requestId});
    const ordinary=createPodibleFetchHandler(db,Date.now());
    const token=rpcToken(repo,app.f.user.id);
    const state=()=>["lifecycle_demands","operations","lifecycle_publications"].map(t=>app.sql("SELECT * FROM "+t));
    const before=state();
    for (const [method,params] of [
      ["library.list",{family}],["library.get",detail],["requests.list",{family}],
      ["items.request",albumRequest],["items.withdraw",{requestId:ordered.requestId}],
    ] as const) {
      const response=await ordinary(new Request("https://podible.invalid/rpc",{
        method:"POST",headers:{authorization:"Bearer "+token,"content-type":"application/json"},
        body:JSON.stringify({jsonrpc:"2.0",id:1,method,params}),
      }));
      const body=await response.json();
      expect(body).toMatchObject({error:{code:-32000,message:method.startsWith("items.")
        ?"Unsupported or ambiguous media family":"Library item not found"}});
      expect(body).not.toHaveProperty("result");
      expect(JSON.stringify(body)).not.toContain("Sunburst");
    }
    expect(()=>operationDispatcher({...app.f.context})).toThrow("Unsupported");
    expect(repo.operations.get("acquisition:"+acquisitionId)?.status).toBe("ready");
    expect(state()).toEqual(before);
    expect(db.run("DELETE FROM lifecycle_version_files WHERE item_id=?",[orderedItem]).changes).toBe(1);
    expect((await app.rpc("library.list",{family})).catalog).toEqual([]);
    expect(await app.rpc("library.get",detail)).toMatchObject({
      catalog:[{itemId:orderedItem,ready:false,files:[],requestIds:[ordered.requestId]}],
    });
    expect(await app.rpc("requests.list",{})).toMatchObject({requests:[{available:true}]});
    db.run("UPDATE lifecycle_versions SET file_manifest=NULL");
    for (const key of families) {
      expect((await app.rpc("library.list",{family:key})).catalog).toEqual([]);
      const mine=await app.rpc("requests.list",{family:key});
      expect(mine.catalog[0]).toMatchObject({requestedByMe:true,ready:false,files:[]});
      expect(mine.catalog.some((entry:{ready:boolean})=>entry.ready)).toBe(false);
    }
    await expect(app.rpc("library.get",detail,1)).rejects.toThrow("not_found");
    expect(await app.rpc("library.get",{bookId:book.id})).toMatchObject({
      book:{ebookStatus:"wanted",audioStatus:"wanted",playback:{audio:null,ebook:null}},
    });
  });
}
