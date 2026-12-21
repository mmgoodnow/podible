import { expect,spyOn,test } from "bun:test";
import { z } from "zod";
import { mkdtemp,realpath,rm,writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { BackgroundWorker } from "../../src/runtime/background-worker";
import { createPodibleFetchHandler } from "../../src/http";
import { album,tracks,offer } from "../fixtures/album";
import { finalizedCanonicalObject } from "../../src/media/canonical-download";
import { orderedInstallation } from "../fixtures/ordered-album";
import { familyById } from "../../src/media/formats";

test("HTTP and the background worker hold an incomplete disc then publish both tracks in catalog order",async()=>{
  const root=await realpath(await mkdtemp(join(tmpdir(),"composition-")));
  const databasePath=join(root,"app.sqlite");
  const db=openDatabase(databasePath);
  const repo=testStores(db);
  const settings=repo.settings.ensureSettings();
  settings.retention.minimumFreeBytes=1024**3;
  repo.settings.updateSettings(settings);
  const user=repo.identity.upsertUser({provider:"local",providerUserId:"listener",username:"listener",isAdmin:false});
  repo.identity.createSession(user.id,hashSessionToken("listener"),null,"browser");
  const worker=new BackgroundWorker({databasePath,entrypoint:new URL("../fixtures/ordered-worker.ts",import.meta.url)});
  const families=orderedInstallation(root);
  using catalog=spyOn(familyById(album.family,families.descriptors).policy,"catalog");
  const server=Bun.serve({hostname:"127.0.0.1",port:0,
    fetch:createPodibleFetchHandler(repo.db,Date.now(),null,{families})});
  const published=join(root,"published.json");
  const until=async(check:()=>boolean)=>{
    const deadline=Date.now()+10000;
    while(!check()){
      if(Date.now()>deadline) throw new Error("Background worker did not reach the expected state");
      await Bun.sleep(20);
    }
  };
  try {
    const initial = await worker.start();
    const response=await fetch(new URL("/rpc",server.url),{
      method:"POST",headers:{cookie:"podible_session=listener","Content-Type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method:"items.request",params:album}),
    });
    const {result:{jobId:id}}=z.object({result:z.object({jobId:z.number().int().positive()})}).parse(await response.json());
    expect(catalog).toHaveBeenCalledWith(album.catalogId,expect.objectContaining({items:tracks}));
    await until(()=>repo.jobs.getJob(id)!.attempt_count>0 && repo.jobs.getJobStatus(id)==="queued");
    expect(await Bun.file(join(root,"daemon.json")).exists()).toBe(true);
    expect(await Bun.file(published).exists()).toBe(false);
    expect(db.query("SELECT * FROM lifecycle_publications").all()).toEqual([]);
    const contentRoot=join(root,"item-content");
    const member=join(root,"downloads","transfer-"+offer("original").transfer.nativeId,"original.flac");
    const path=await realpath(member);
    expect(path.startsWith(join(contentRoot,"files")+"/")).toBe(true);
    const proof = await finalizedCanonicalObject(contentRoot,path);
    expect(proof).not.toBeNull();
    expect(Buffer.from(await Bun.file(path).arrayBuffer())).toEqual(Buffer.alloc(4096,"original"));
    const restarted = await worker.restart();
    expect(restarted.threadId).not.toBe(initial.threadId);
    expect(await Bun.file(published).exists()).toBe(false);
    await writeFile(join(root,"complete.cue"),"");
    await until(()=>repo.jobs.getJobStatus(id)==="succeeded");
    expect(await Bun.file(published).json()).toEqual(tracks.map(track=>({itemId:track.id,
      files:[{id:proof!.id,path,sizeBytes:4096}]})));
    expect(db.query("SELECT count(*),count(DISTINCT version_id) FROM lifecycle_publications WHERE status='active'").values()).toEqual([[2,1]]);
    expect(db.query("SELECT count(*) FROM lifecycle_files").values()).toEqual([[1]]);
  } finally {
    await server.stop(true);
    await worker.stop();
    db.close();
    await rm(root,{recursive:true,force:true});
  }
},30000);
