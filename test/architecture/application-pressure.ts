import { expect, spyOn } from "bun:test";
import { copyFileSync, existsSync, linkSync, readFileSync, renameSync, statSync } from "node:fs";
import { join } from "node:path";
import * as pressure from "@podible/engine/retention";
import { LifecycleStore } from "@podible/lifecycle/store";
import { createPodibleFetchHandler } from "../../src/http";
import { linkFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";
import { bindWorkerFamilies } from "../../src/runtime/family-host";
import { workerInvoker } from "../../src/worker/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { album, albumIntegrations, day, itemIds, offer, workId } from "../fixtures/album";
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

async function library(f: Host) {
  const disc = albumIntegrations(f.root);
  const families = linkFamilies([...productionFamilies, orderedRegistration(disc.policy)], disc.clients);
  const serve = createPodibleFetchHandler(f.db, Date.now(), null, {families});
  const authorization = "Bearer " + rpcToken(f.repo, f.user.id);
  const request = async () => {
    const response = await serve(new Request("https://podible.invalid/rpc", {
      method: "POST", headers: {authorization, "Content-Type":"application/json"},
      body: JSON.stringify({jsonrpc:"2.0", id:1, method:"items.request", params:album}),
    }));
    expect(response.status).toBe(200);
    const {result} = await response.json() as {result:{requestId:string; jobId:number}};
    expect(result.requestId).toBeString();
    expect(result.jobId).toBeGreaterThan(0);
    return result;
  };
  const services = {...bindWorkerFamilies(families), retentionAdapters:f.adapters};
  const finish = (id: number) => dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(id) === "succeeded");
  const initial = await request();
  await finish(initial.jobId);
  const version = [...disc.published.keys()][0]!;
  const canonical = disc.disc("original");
  const seed = disc.downloads.get(offer("original").transfer.nativeId)!;
  const bytes = readFileSync(canonical.path);
  expect(bytes).toEqual(Buffer.alloc(4096, "original"));
  expect(statSync(seed).ino).toBe(statSync(canonical.path).ino);
  copyFileSync(canonical.path, seed + ".new");
  renameSync(seed + ".new", seed);
  expect(statSync(seed).ino).not.toBe(statSync(canonical.path).ino);
  function play(id: string) {
    const row = disc.published.get(version)!.find(track => track.itemId === id)!;
    expect(row.files.map(file => file.path)).toEqual([canonical.path]);
    expect(readFileSync(row.files[0]!.path)).toEqual(bytes);
    f.repo.itemJobs.store.accessed(id, version);
  }
  f.adapters.now = () => Date.now() + 91 * day * 1000;
  return {disc, families, serve, authorization, request, initial, services, finish, version, canonical, seed, bytes, play};
}

const cleanup = (f: Host) => f.repo.jobs.createJob({type:"retention_cleanup", maxAttempts:1}).id;
const allocation = (file: string) => statSync(file).blocks * 512;

export async function rankFamilies() {
  using network = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network"));
  await using f = await fixture();
  // Exercise real statfs for both the pressure trigger and receipts.
  f.settings.retention.minimumFreeBytes = Number.MAX_SAFE_INTEGER;
  f.adapters.observeDisk = observeRetentionDisk;
  await using season = await addSeason({}, f);
  const movie = await f.add(71, 4);
  const book = await addEdition(f);
  const {disc, families, serve, authorization, services, version, canonical, seed, bytes, play} = await library(f);
  const asset = f.repo.assets.listAssetsByBook(book.book.id)[0]!;
  const download = await serve(new Request("https://podible.invalid/ebook/" + asset.id, {headers:{authorization}}));
  expect(download.status).toBe(200);
  expect(Buffer.from(await download.arrayBuffer())).toEqual(readFileSync(book.file));
  new LifecycleStore(f.db, () => new Date(Date.now() + day * 1000).toISOString()).accessed(book.item, book.version);
  for (const id of itemIds) play(id);
  const before = history(f);
  // Podible has already registered two video transfers on other clients.
  const transfer = offer("original").transfer;
  const localId = before.transfers.find(([id]) => id === transfer.id)![3];
  expect(localId).not.toBe(disc.records.get(transfer.id)!.id);
  expect(before.notices.length).toBeGreaterThan(0);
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
  f.repo.jobs.retryJob(first);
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
    [itemIds, true, 1, [1,1], plannedBytes[2]],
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
  using recent = spyOn(disc.clients.indexer, "recent").mockResolvedValue([{workId, offers:[offer("original")]}]);
  using search = spyOn(disc.clients.indexer, "search");
  const restarted = operationDispatcher({...f.context, ...bindWorkerFamilies(families), indexerFeedMediaSources:async () => []});
  const sync = f.repo.jobs.createJob({type:"indexer_feed_sync"}).id;
  expect(await restarted()).toBe(true);
  expect(f.repo.jobs.getJobStatus(sync)).toBe("succeeded");
  expect(recent.mock.calls).toEqual([[album.family]]);
  expect(await restarted()).toBe(false);
  for (const item of [...itemIds, ...episodes])
    expect(f.repo.itemJobs.store.item(item)).toMatchObject({claims:1, active:null, evicted:true});
  for (const item of itemIds) expect(f.repo.itemJobs.store.usage(item,version).days).toBe(1);
  expect(disc.published.size).toBe(0);
  expect(disc.registrations).toEqual(["original"]);
  expect(disc.rpc.sends).toEqual([]);
  expect(search).not.toHaveBeenCalled();
  expect(history(f)).toEqual(before);
  expect(network).not.toHaveBeenCalled();
}

async function lateSeed(f: Host, {families, authorization, canonical, disc, version, bytes}: Awaited<ReturnType<typeof library>>) {
  const alias = "other-seed";
  const hash = "d".repeat(40);
  const torrents = [{hashString:hash, name:alias, downloadDir:f.root,
    files:[{name:alias, length:bytes.length, bytesCompleted:bytes.length}]}];
  const serve = createPodibleFetchHandler(f.db, Date.now(), null, {families, rpcProviders:{"admin-web":{
    inventoryConnection:{clientId, async listHashes() { return {torrents}; },
      async get(ids) { expect(ids).toEqual([hash]); return {torrents}; }},
  }}});
  const journal = () => f.db.query("SELECT * FROM lifecycle_evictions").values();
  const before = journal();
  const reads = disc.rpc.reads.length;
  const observe = f.adapters.observeDisk!;
  let imported = false;
  f.adapters.observeDisk = async root => {
    if (!imported && disc.rpc.reads.length > reads) {
      imported = true;
      expect(f.db.inTransaction).toBe(false);
      linkSync(canonical.path, join(f.root,alias));
      const response = await serve(new Request("https://podible.invalid/rpc", {
        method:"POST", headers:{authorization, "Content-Type":"application/json"},
        body:JSON.stringify({jsonrpc:"2.0", id:2, method:"adminWeb.importInventory", params:{transmission:true}}),
      }));
      expect(await response.json()).toMatchObject({result:{transfers:1, files:1, unresolved:0}});
    }
    return observe(root);
  };
  const tick = operationDispatcher({...f.context, ...bindWorkerFamilies(families), retentionAdapters:f.adapters});
  const job = cleanup(f);
  await expect(tick()).rejects.toThrow("Removal inventory changed");
  expect(imported).toBe(true);
  expect(journal()).toEqual(before);
  f.repo.jobs.retryJob(job);
  expect(await tick()).toBe(true);
  expect(f.repo.jobs.getJobStatus(job)).toBe("succeeded");
  await f.reopen();
  expect(journal()).toEqual(before);
  expect(f.db.query("SELECT native_id,file_id FROM lifecycle_seed_files s JOIN lifecycle_transfers t ON t.id=s.transfer_id")
    .values()).toEqual([[hash,canonical.id]]);
  expect(readFileSync(join(f.root,alias))).toEqual(bytes);
  expect(statSync(join(f.root,alias)).ino).toBe(statSync(canonical.path).ino);
  for (const item of itemIds) expect(f.repo.itemJobs.store.item(item)).toMatchObject({active:version, evicted:false});
}

export async function protectItems() {
  using network = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network"));
  await using f = await fixture();
  const app = await library(f);
  const {disc, canonical, bytes, seed, play, version, finish, request, initial} = app;
  const before = history(f);
  const inode = statSync(canonical.path).ino;
  using search = spyOn(disc.clients.indexer, "search");
  play(itemIds[0]!);
  await finish(cleanup(f));
  expect(f.db.query("SELECT * FROM lifecycle_evictions").all()).toEqual([]);
  expect(history(f)).toEqual(before);
  play(itemIds[1]!);
  let renewal: number | undefined;
  f.adapters.afterCheckpoint = async step => {
    if (step !== "file-staged") return;
    expect(existsSync(canonical.path)).toBe(false);
    const renewed = await request();
    expect(renewed.requestId).toBe(initial.requestId);
    renewal = renewed.jobId;
  };
  await finish(cleanup(f));
  expect(renewal).toBeDefined();
  delete f.adapters.afterCheckpoint;
  await finish(renewal!);
  await f.reopen();
  expect(f.db.query("SELECT result_json ->> '$.outcome',result_json ->> '$.present[0]' FROM lifecycle_evictions")
    .values()).toEqual([["superseded", canonical.id]]);
  for (const item of itemIds) expect(f.repo.itemJobs.store.item(item)).toMatchObject({active:version, evicted:false, claims:1});
  expect(statSync(canonical.path).ino).toBe(inode);
  expect(readFileSync(canonical.path)).toEqual(bytes);
  expect(readFileSync(seed)).toEqual(bytes);
  expect(history(f)).toMatchObject({claims:before.claims, notices:before.notices, transfers:before.transfers});
  await lateSeed(f, app);
  expect(disc.published.get(version)!.map(row => row.itemId).sort()).toEqual(itemIds);
  expect(disc.registrations).toEqual(["original"]);
  expect(disc.rpc.sends).toEqual([]);
  expect(search).not.toHaveBeenCalled();
  expect(history(f)).toMatchObject({claims:before.claims, notices:before.notices});
  expect(network).not.toHaveBeenCalled();
}
