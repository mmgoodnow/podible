import { expect, spyOn } from "bun:test";
import { existsSync, lstatSync, readFileSync, renameSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";
import * as pressure from "@podible/engine/retention";
import { LifecycleStore } from "@podible/lifecycle/store";
import { createPodibleFetchHandler } from "../../src/http";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";
import { workerInvoker } from "../../src/worker/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { recording } from "../fixtures/ordered-journey";
import { albumRegistration } from "../fixtures/album-family/lifecycle";
import { addEdition, clientId, fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { fixture as addSeason } from "../fixtures/whole-season";
import { dispatchUntil } from "./upgrade";

type Host = Awaited<ReturnType<typeof fixture>>;

function history(f: Host) {
  return {
    claims: f.db.query("SELECT * FROM lifecycle_demands ORDER BY id,item_id").values(),
    notices: f.db.query("SELECT * FROM app_state WHERE key LIKE 'notifications:%' ORDER BY key").values(),
    acquisitions: f.db.query("SELECT id,reason,status FROM lifecycle_acquisitions ORDER BY id").values(),
    transfers: f.db.query("SELECT id,client_id,native_id,registration_id FROM lifecycle_transfers ORDER BY id").values(),
  };
}

const day=86_400;

export async function acquiredRecording(f:Host, verifyProtection=false) {
  const disc=recording(f,clientId);
  const {items,client,nativeId,bytes}=disc;
  const services={lifecycleReaders:[albumRegistration],retentionAdapters:f.adapters};
  const ref={clientId,nativeId};
  const initial=await disc.request();
  {
    using ports=disc.io.ports();
    await dispatchUntil(f,disc.services,()=>f.repo.operations.get("acquisition:"+initial.acquisitionId)?.status==="done");
  }
  const [canonical]=f.db.query<{id:string;path:string;version:string},[string]>(`
    SELECT f.id,f.path,p.version_id AS version FROM lifecycle_publications p
    JOIN lifecycle_version_files v USING(item_id,version_id) JOIN lifecycle_files f ON f.id=v.file_id
    WHERE p.item_id=? AND p.status='active'`).all(items[0]!);
  expect(canonical).toBeDefined();
  const {version}=canonical!;
  expect(readFileSync(canonical!.path)).toEqual(bytes);
  const seed=(await client.files(ref))[0]!.path;
  expect(readFileSync(seed)).toEqual(bytes);
  expect(statSync(seed).ino).toBe(statSync(canonical!.path).ino);
  for (const item of items) {
    expect(f.repo.itemJobs.store.item(item)).toMatchObject({active:version,claims:1});
    f.repo.itemJobs.store.accessed(item,version);
    expect(f.repo.itemJobs.store.usage(item,version).days).toBe(1);
  }
  f.adapters.now=()=>Date.now()+91*day*1000;
  const finish=(id:number)=>dispatchUntil(f,services,()=>f.repo.jobs.getJobStatus(id)==="succeeded");
  if (verifyProtection) {
    await finish(cleanup(f));
    expect(f.db.query("SELECT id FROM lifecycle_evictions").all()).toEqual([]);
    expect(readFileSync(seed)).toEqual(bytes);
  }
  // Simulate a daemon that has since downloaded its own bytes. Never write through a view.
  expect(lstatSync(seed).isSymbolicLink()).toBe(true);
  writeFileSync(seed+".independent",bytes,{flag:"wx"});
  renameSync(seed+".independent",seed);
  expect(statSync(seed).ino).not.toBe(statSync(canonical!.path).ino);
  // Match the directory supplied to torrent-add, scoped to this registration.
  const {location}=await client.inspect(ref);
  const downloadDir=join(client.root,location.relativePath);
  expect(seed.startsWith(downloadDir+"/")).toBe(true);
  f.torrents.set(nativeId,{hashString:nativeId,downloadDir,labels:["Podible Books"],
    files:[{name:relative(downloadDir,seed),length:bytes.length,bytesCompleted:bytes.length}],
    leftUntilDone:0,secondsSeeding:0,error:0,status:6});
  if (verifyProtection) {
    // Different inode and equal size do not establish a surviving seed.
    writeFileSync(seed,Buffer.alloc(bytes.length,0xfe));
    await finish(cleanup(f));
    expect(f.db.query("SELECT id FROM lifecycle_evictions").all()).toEqual([]);
    expect(readFileSync(canonical!.path)).toEqual(bytes);
    writeFileSync(seed,bytes);
  }
  return {...disc,services,canonical:canonical!,seed,version,ref,finish,initial};
}

const cleanup = (f: Host) => f.repo.jobs.schedule({type:"retention_cleanup", maxAttempts:1}).id;
const allocation = (file: string) => statSync(file).blocks * 512;

export async function rankFamilies() {
  using network = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network"));
  await using f = await fixture();
  // Exercise real statfs for both the pressure trigger and receipts.
  const minimum=Number.MAX_SAFE_INTEGER;
  f.adapters.observeDisk = observeRetentionDisk;
  await using season = await addSeason({}, f);
  const movie = await f.add(71, 4);
  const book = await addEdition(f);
  const {client,items:itemIds,services,version,canonical,seed,bytes,nativeId} = await acquiredRecording(f);
  const serve=createPodibleFetchHandler(f.db,Date.now(),null,{lifecycleReaders:services.lifecycleReaders});
  const authorization="Bearer "+rpcToken(f.repo,f.user.id);
  f.settings.retention.minimumFreeBytes = minimum;
  f.repo.settings.updateSettings(f.settings);
  const asset = f.repo.assets.listAssetsByBook(book.book.id)[0]!;
  const download = await serve(new Request("https://podible.invalid/ebook/" + asset.id, {headers:{authorization}}));
  expect(download.status).toBe(200);
  expect(Buffer.from(await download.arrayBuffer())).toEqual(readFileSync(book.file));
  new LifecycleStore(f.db, () => new Date(Date.now() + day * 1000).toISOString()).accessed(book.item, book.version);
  const before=history(f);
  expect(before.transfers.filter(row=>row[2]===nativeId)).toHaveLength(1);
  using watch = spyOn(f.adapters, "watchHistory").mockResolvedValueOnce({
    ...f.watches.get(71)!, playCount:1, lastViewedAt:"2020-01-01T00:00:00.000Z",
  });
  const tick = operationDispatcher({...f.context, ...services, tvRetentionAdapters:season.adapters});
  const paths = [book.file, movie.canonical, canonical.path, ...season.files.map(file => file.canonical)];
  const device = String(statSync(book.file).dev);
  for (const path of paths) expect(String(statSync(path).dev)).toBe(device);
  const plannedBytes = paths.map(allocation);
  const first = cleanup(f);
  await expect(tick()).rejects.toThrow("Movie pressure evidence changed");
  expect(watch.mock.calls.map(([input]) => input.tmdbId)).toEqual([71,71]);
  expect(f.repo.retention.removals.forJob(first)).toEqual([]);
  expect(f.repo.movies.target(movie.requested.targetId)?.active_version_id).toBe(movie.versionId);
  expect(paths.every(path => existsSync(path))).toBe(true);
  expect(history(f)).toEqual(before);
  f.repo.jobs.retry(first);
  const receipt = (job: number) => {
    const rows = f.db.query<{plan_json:string; result_json:string}, [number]>(
      "SELECT plan_json,result_json FROM lifecycle_evictions WHERE job_id=? AND finished_at IS NOT NULL").all(job);
    expect(rows).toHaveLength(1);
    const result = JSON.parse(rows[0]!.result_json);
    expect(result).toMatchObject({outcome:"evicted", present:[], diskBefore:{device}, diskAfter:{device},
      attributedFreedBytes:null, observedAvailableDeltaBytes:result.diskAfter.availableBytes-result.diskBefore.availableBytes});
    return {plan:JSON.parse(rows[0]!.plan_json), result};
  };
  using invoked = spyOn(workerInvoker, "invoke");
  using decisions = spyOn(pressure, "relievePressure");
  using pages = spyOn(pressure, "auditPressurePage");
  expect(await tick()).toBe(true);
  expect(invoked.mock.calls.map(([kind]) => kind)).toEqual(["retention_cleanup"]);
  expect(decisions.mock.calls.map(([sources]) => sources.length)).toEqual([4]);
  const options = (await Promise.all(pages.mock.results.map(r => {
    if (r.type !== "return") throw Error("Incomplete pressure audit");
    return r.value;
  }))).flat();
  const episodes = season.request.episodeIds.map(id => "tv:" + season.scope.targetId + ":" + id);
  // Registration order controls enumeration, not which removal wins.
  const byItems = <T extends readonly [readonly string[], ...unknown[]]>(rows:T[]) =>
    rows.sort(([a],[b]) => JSON.stringify(a).localeCompare(JSON.stringify(b)));
  expect(byItems(options.map(o => [o.items ?? [o.key], o.eligible, o.requests, o.history.map(h => h.playCount),
    o.reclaimableBytes] as const))).toEqual(byItems([
    [episodes, true, 1, [1,1,1], plannedBytes.slice(3).reduce((a,b) => a+b)],
    [["movie:" + movie.requested.targetId], true, 1, [4], plannedBytes[1]],
    [[book.item], true, 1, [2], plannedBytes[0]],
    [itemIds, true, 1, [1], plannedBytes[2]],
  ]));
  // One older play per episode ties one play per track, not three vs two.
  expect(receipt(first).result.absent.sort()).toEqual(season.files.map(file => file.id).sort());
  expect(paths.map(path => existsSync(path))).toEqual([true,true,true,false,false,false]);
  for (const file of season.files) expect(readFileSync(file.seed)).toEqual(file.bytes);
  expect(history(f)).toEqual(before);
  const second = cleanup(f);
  expect(await tick()).toBe(true);
  const {plan,result} = receipt(second);
  expect(plan.members.map((row:{item:string}) => row.item)).toEqual(itemIds);
  expect(plan.files).toMatchObject([{id:canonical.id, reclaimableBytes:plannedBytes[2]}]);
  expect(result.absent).toEqual([canonical.id]);
  expect(existsSync(canonical.path)).toBe(false);
  expect(readFileSync(seed)).toEqual(bytes);
  expect(readFileSync(movie.canonical)).toEqual(readFileSync(movie.seed));
  expect(readFileSync(book.link)).toEqual(readFileSync(book.file));
  expect(new Set([...f.rpcCalls, ...season.rpcCalls])).toEqual(new Set(["torrent-get"]));
  await f.reopen();
  const restarted = operationDispatcher({...f.context,...services,indexerFeedMediaSources:async()=>[]});
  const sync = f.repo.jobs.schedule({type:"indexer_feed_sync"}).id;
  expect(await restarted()).toBe(true);
  expect(f.repo.jobs.getJobStatus(sync)).toBe("succeeded");
  expect(await restarted()).toBe(false);
  for (const item of [...itemIds, ...episodes])
    expect(f.repo.itemJobs.store.item(item)).toMatchObject({claims:1, active:null, evicted:true});
  for (const item of itemIds) expect(f.repo.itemJobs.store.usage(item,version).days).toBe(1);
  expect(client.adds).toEqual([nativeId]);
  expect(client.controls).toEqual([]);
  expect(history(f)).toEqual(before);
  expect(network).not.toHaveBeenCalled();
}

export async function protectItems() {
  using network=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network"));
  await using f=await fixture();
  const {items,canonical,seed,client,bytes,version,finish,request,initial,nativeId,services}=await acquiredRecording(f,true);
  const before=history(f);
  const inode=statSync(canonical.path).ino;
  let renewed:string|null=null;
  f.adapters.afterCheckpoint=async step=>{
    if(step!=="file-staged")return;
    expect(existsSync(canonical.path)).toBe(false);
    const again=await request();
    expect(again.requestId).toBe(initial.requestId);
    renewed=again.acquisitionId;
  };
  await finish(cleanup(f));
  expect(renewed).toBeString();
  delete f.adapters.afterCheckpoint;
  await f.reopen();
  expect(f.db.query("SELECT result_json ->> '$.outcome',result_json ->> '$.present[0]' FROM lifecycle_evictions")
    .values()).toEqual([["superseded",canonical.id]]);
  for(const item of items) expect(f.repo.itemJobs.store.item(item)).toMatchObject({active:version,evicted:false,claims:1});
  expect(statSync(canonical.path).ino).toBe(inode);
  expect(readFileSync(canonical.path)).toEqual(bytes);
  expect(readFileSync(seed)).toEqual(bytes);
  expect(history(f)).toMatchObject({claims:before.claims,notices:before.notices,transfers:before.transfers});
  // Settle the request admitted while the object was detached. The engine
  // consumes the rollback receipt without a search, add or second notice.
  const resume=operationDispatcher({...f.context,...services});
  expect(await resume()).toBe(true);
  expect(f.repo.operations.get("acquisition:"+renewed)?.status).toBe("done");
  expect(f.db.query("SELECT id FROM lifecycle_acquisitions WHERE status='open'").values()).toEqual([]);
  expect(history(f)).toMatchObject({claims:before.claims,notices:before.notices,transfers:before.transfers});
  // An independently observed seed appearing after the audit also fences removal.
  const alias="other-seed", hash="d".repeat(40);
  const torrents=[{hashString:hash,name:alias,downloadDir:f.root,
    files:[{name:alias,length:bytes.length,bytesCompleted:bytes.length}]}];
  const serve=createPodibleFetchHandler(f.db,Date.now(),null,{lifecycleReaders:services.lifecycleReaders,rpcProviders:{"admin-web":{
    inventoryConnection:{clientId,async listHashes(){return {torrents};},
      async get(ids){expect(ids).toEqual([hash]);return {torrents};}},
  }}});
  const authorization="Bearer "+rpcToken(f.repo,f.user.id);
  const journal=()=>f.db.query("SELECT * FROM lifecycle_evictions").values();
  const existing=journal(),reads=f.rpcCalls.length,observe=f.adapters.observeDisk!;
  let imported=false, receipt:unknown;
  f.adapters.observeDisk=async root=>{
    if(!imported && f.rpcCalls.length>reads) {
      imported=true;
      expect(f.db.inTransaction).toBe(false);
      symlinkSync(canonical.path,join(f.root,alias));
      const response=await serve(new Request("https://podible.invalid/rpc",{
        method:"POST",headers:{authorization,"Content-Type":"application/json"},
        body:JSON.stringify({jsonrpc:"2.0",id:2,method:"adminWeb.importInventory",params:{transmission:true}}),
      }));
      receipt=await response.json();
    }
    return observe(root);
  };
  const tick=operationDispatcher({...f.context,...services});
  const job=cleanup(f);
  await expect(tick()).rejects.toThrow("Removal inventory changed");
  expect(receipt).toMatchObject({result:{transfers:1,files:1,unresolved:0}});
  expect(journal()).toEqual(existing);
  f.repo.jobs.retry(job);
  expect(await tick()).toBe(true);
  expect(f.repo.jobs.getJobStatus(job)).toBe("succeeded");
  await f.reopen();
  expect(journal()).toEqual(existing);
  expect(f.db.query("SELECT native_id,file_id FROM lifecycle_seed_files s JOIN lifecycle_transfers t ON t.id=s.transfer_id")
    .values()).toContainEqual([hash,canonical.id]);
  expect(readFileSync(join(f.root,alias))).toEqual(bytes);
  expect(statSync(join(f.root,alias)).ino).toBe(inode);
  expect(client.adds).toEqual([nativeId]);
  expect(client.controls).toEqual([]);
  expect(network).not.toHaveBeenCalled();
}
