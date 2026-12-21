import { test, expect } from "bun:test";
import { randomUUID } from "node:crypto";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { movieLibrary } from "../fixtures/movie-library";
import { catalog } from "../fixtures/tv-services";
import { orderedInstallation } from "../fixtures/ordered-album";
import { album } from "../fixtures/album";

test("private requests reject unrelated viewers, stale ids and cross-site writes on the live HTTP router",async()=>{
  const s=await movieLibrary();
  try {
    const {repo,user,request}=s;
    const second=repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other",isAdmin:false});
    const admin=repo.identity.upsertUser({provider:"local",providerUserId:"operator",username:"operator",isAdmin:true});
    for(const [key,person] of [["owner",user],["other",second],["admin",admin],["app",second]] as const)
      repo.identity.createSession(person.id,hashSessionToken(key),null,key==="app"?"app":"browser");
    const handle=createPodibleFetchHandler(repo.db,Date.now(),null,{families:orderedInstallation(s.root)});
    const call=async(key:string,method:string,params:object={},origin="https://library.invalid")=>{
      const headers=new Headers({"Content-Type":"application/json",origin});
      if(key==="app") headers.set("Authorization","Bearer app");
      else if(key) headers.set("Cookie","podible_session="+key);
      const response=await handle(new Request("https://library.invalid/rpc",{method:"POST",headers,
        body:JSON.stringify({id:1,jsonrpc:"2.0",method,params})}));
      return await response.json() as {result?:any;error?:{code:number}};
    };
    const help=(await call("","help")).result.methods as {name:string;auth:string}[];
    expect(help.filter(m=>m.auth==="public").map(m=>m.name)).toEqual([
      "auth.beginAppLogin","auth.exchange","help","system.health","system.server",
    ]);
    expect((await call("","system.health")).result).toEqual({ok:true});
    expect((await call("admin","system.health")).result.queueSize).toBe(0);
    for(const method of help) {
      if(method.auth!=="public") expect((await call("",method.name)).error?.code,method.name).toBe(-32001);
      if(method.auth==="admin") expect((await call("app",method.name)).error?.code,method.name).toBe(-32003);
    }
    const entry=catalog();
    const tv=repo.tv.request(user.id,entry,defaultVideoQualityPolicy,[entry.episodes[0]!.key]);
    const book=repo.catalog.createBook({title:"Private",author:"An author",addedByUserId:user.id});
    const record=(await call("owner","items.request",album)).result;
    expect(record.requestId).toBeString();
    for(const [method,id] of [
      ["requests.get",request.requestId],["requests.retry",request.requestId],
      ["requests.checkUpgrade",request.requestId],["requests.withdraw",request.requestId],
      ["requests.searchReleases",request.requestId],["requests.selectRelease",request.requestId],
      ["tv.myRequest",tv.requestId],["tv.retryMyRequest",tv.requestId],["tv.withdraw",tv.requestId],
      ["items.withdraw",record.requestId],["items.reuse",record.requestId],["items.upgrade",record.requestId],
    ] as const){
      const params={requestId:id,...(method==="requests.selectRelease" && {searchId:randomUUID(),resultIndex:0})};
      for(const actor of ["other","app"]) {
        const denied=await call(actor,method,params);
        expect(denied.error?.code,method).toBeOneOf([-32000,-32003]);
      }
      const stale=await call("owner",method,{...params,requestId:method.startsWith("items.")?randomUUID():999999});
      expect(stale.error?.code,method).toBeOneOf([-32000,-32003]);
    }
    expect((await call("owner","items.request",{...album,family:"unknown"})).error).toBeDefined();
    expect((await call("app","library.withdraw",{bookId:book.id})).result.withdrawn).toBe(false);
    expect(repo.catalog.claims({id:book.id,addedAt:book.added_at})).toHaveLength(1);
    for(const [method,params] of [["library.withdraw",{bookId:book.id}],["requests.withdraw",{requestId:request.requestId}],
      ["tv.withdraw",{requestId:tv.requestId}],["items.withdraw",{requestId:record.requestId}]] as const){
      expect((await call("owner",method,params,"https://other.invalid")).error?.code).toBe(-32003);
      expect((await call("owner",method,params)).result,method).toBeDefined();
    }
    expect(repo.movies.requestById(request.requestId)?.withdrawn_at).toBeTruthy();
    expect(repo.tv.requestById(tv.requestId)?.withdrawn_at).toBeTruthy();
    expect(repo.catalog.claims({id:book.id,addedAt:book.added_at})).toHaveLength(0);
  } finally {await s.close();}
});
