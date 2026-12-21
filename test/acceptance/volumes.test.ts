import { expect, test } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdtemp, mkdir, realpath, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { addEdition, clientId, fixture } from "../fixtures/pressure";
import { InventoryStore } from "@podible/lifecycle/store";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { randomUUID } from "node:crypto";

// Keep the second volume isolated from both the SQLite journal and the
// ordinary temp directory. Never recursively clean up a live mountpoint.
async function otherVolume() {
  if (process.platform==="linux") {
    const root=await mkdtemp("/dev/shm/podible-");
    return {root,async [Symbol.asyncDispose](){await rm(root,{recursive:true});}};
  }
  const dir=await realpath(await mkdtemp(join(tmpdir(),"podible-disks-")));
  const image=join(dir,"scratch.dmg"), root=join(dir,"mounted");
  await mkdir(root);
  execFileSync("hdiutil",["create","-size","32m","-fs","HFS+","-nospotlight",image]);
  execFileSync("hdiutil",["attach","-nobrowse","-mountpoint",root,image]);
  return {root,async [Symbol.asyncDispose](){
    execFileSync("hdiutil",["detach",root]);
    await rm(dir,{recursive:true});
  }};
}

test("two devices recover one removal at a time with independent free space and protected seeds",async()=>{
  await using volume=await otherVolume();
  await using f=await fixture();
  expect((await stat(volume.root)).dev).not.toBe((await stat(f.root)).dev);
  const movie=await f.add(1);
  const protectedMovie=await f.add(2);
  f.watches.get(2)!.activePlayback="active";
  const seeded=await f.add(3,1,365);
  const extra=new TorrentRecordsRepo(f.db).reserve({clientId,nativeId:"f".repeat(40)},
    {rootId:"movies",relativePath:"extra"},"extra");
  f.db.transaction(()=>{
    new InventoryStore(f.db).recordSeed("torrent:"+extra.id,extra.id,randomUUID(),new Date().toISOString(),
      [{key:seeded.fileId,id:"managed:"+seeded.fileId,mayArriveLater:true}]);
  })();
  const {file}=await addEdition(f,volume.root);
  const {adapters}=f;
  const initial=await observeRetentionDisk(volume.root);
  expect(initial.state).toBe("known");
  const main=await observeRetentionDisk(f.contentRoot);
  expect(main.state).toBe("known");
  const booksFirst=initial.availableBytes! < main.availableBytes!;
  f.settings.retention.minimumFreeBytes=Math.max(main.availableBytes!,initial.availableBytes!)+1024**3;
  f.repo.settings.updateSettings(f.settings);
  adapters.observeDisk=observeRetentionDisk;
  const tick=()=>operationDispatcher({...f.context,retentionAdapters:adapters})();
  const removals=()=>f.db.query<{result_json:string|null},[]>("SELECT result_json FROM lifecycle_evictions ORDER BY rowid").all();
  for (let i=0;i<2;i++) {
    const job=f.repo.jobs.createJob({type:"retention_cleanup",maxAttempts:1});
    adapters.afterCheckpoint=name=>{if(name==="file-unlinked")throw new Error("interrupted after unlink");};
    await expect(tick()).rejects.toThrow("interrupted after unlink");
    expect(removals()).toHaveLength(i+1);
    expect(removals()[i]!.result_json).toBeNull();
    delete adapters.afterCheckpoint;
    await f.reopen();
    f.repo.jobs.retryJob(job.id);
    await tick();
    expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
    expect(removals()).toHaveLength(i+1);
    const receipt=JSON.parse(removals()[i]!.result_json!);
    const disk=(i===0)===booksFirst ? initial : main;
    expect(receipt.diskBefore.device).toBe(disk.device);
    expect(receipt.diskAfter.device).toBe(disk.device);
    expect(receipt.observedAvailableDeltaBytes).toBe(receipt.diskAfter.availableBytes-receipt.diskBefore.availableBytes);
    expect(receipt.attributedFreedBytes).toBeNull();
    expect(await Bun.file(file).exists()).toBe(!booksFirst && i===0);
    expect(await Bun.file(movie.canonical).exists()).toBe(booksFirst && i===0);
    expect(await Bun.file(seeded.canonical).exists()).toBe(true);
    expect(await Bun.file(protectedMovie.canonical).exists()).toBe(true);
    expect(await Bun.file(movie.seed).exists()).toBe(true);
    expect(new Set(f.rpcCalls)).toEqual(new Set(["torrent-get"]));
  }
},60000);
