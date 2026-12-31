import { activeItems } from "../../src/runtime/persistence/engine-seed-scope";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import { forCrossSeedOffer, forCrossSeedPlan, forSelectedCopyOffer } from "../fixtures/inputs";
import { MetainfoHold } from "../../src/media/metainfo-client";
import { test, expect, setSystemTime, spyOn } from "bun:test";
import { promises as fs } from "node:fs";
import path from "node:path";
import bencode from "bencode";
import { createHash, randomUUID } from "node:crypto";
import { InventoryStore } from "@podible/lifecycle/store";
import { descriptor } from "@podible/lifecycle/engine-commit";
import { lastDecision } from "@podible/lifecycle/engine-decision";
import { openDatabase } from "../../src/db";
import { previousDatabase } from "../fixtures/operation-upgrade";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { MetainfoHttpError } from "../../src/media/offers";
import { fixtureMovie } from "../fixtures/movie-services";
import { enqueueReuse } from "../../src/runtime/persistence/engine-reuse";
import { crossSeedCommandSchema, crossSeedCommandHash, seedCommandHash } from "../../src/media/cross-seed-state";
import { crossSeedPlan, reuseCandidate } from "../../src/media/cross-seed";
import { selectedCopyOffer } from "../../src/media/selected-copies";
import { reuseWork } from "../../src/db/lifecycle/acquisition-schedule";
import { type DownloadLocation } from "../../src/media/torrent-client";
import { fixture as library } from "../fixtures/pressure";
import { mirror, original, retain, seedLibrary, seedPorts } from "../fixtures/seed-library";
import { calls, external, presentFeed, release, sourceRow, type Offering } from "../architecture/lifecycle-client";
import * as offers from "../../src/media/offers";
import { scenario } from "../architecture/lifecycle-library";
import * as layout from "../../src/media/reuse-layout";
import { fixture } from "../fixtures/cross-seed";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { adminWebRouter } from "../../src/rpc/admin-web-router";

test.each(["http","network"])("detached Activity explains a failed reuse step and clears it on retry: %s", async fault => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const error=fault==="http" ? new MetainfoHttpError(401,5000) : new Error("private podible:metainfo-http:429");
  using metainfo=spyOn(offers,"fetchReleaseMetainfo").mockRejectedValue(error);
  const {id}=app.owner(command);
  const token=rpcToken(f.repo,"admin");
  const activity=async()=>(await rpcContext(f.repo,token).execute(adminWebRouter.routes.ops,{})).incidents;
  const code=fault==="http" ? "podible:metainfo-http:401" : "reuse-metainfo";
  // Interleave each genuine failure with a provider hold. Only the fifth
  // failure should exhaust the budget and appear in Activity.
  try {
    setSystemTime(Date.now());
    for (let failures=1;failures<=5;failures++) {
      await expect(ports.tick()).rejects.toBe(error);
      const failed=app.owner(command);
      expect(failed).toMatchObject({failures,failure:code,lease:null,status:failures===5 ? "failed" : "ready"});
      if (failures===5) break;
      setSystemTime(failed.due_ms);
      metainfo.mockRejectedValueOnce(new MetainfoHttpError(429,60_000));
      expect(await ports.tick()).toBe(true);
      const held=app.owner(command);
      expect(held).toMatchObject({failures,failure:code,lease:null,status:"ready",due_ms:Date.now()+60_000});
      expect((await activity()).some(row=>row.code==="reuse-metainfo" || row.code==="provider-cooldown")).toBe(false);
      expect(f.repo.operations.wake(id)).toBe(true);
      setSystemTime(held.due_ms-1);
      expect(await ports.tick()).toBe(false);
      expect(metainfo).toHaveBeenCalledTimes(failures*2);
      setSystemTime(held.due_ms);
    }
  } finally { setSystemTime(); }
  expect(metainfo).toHaveBeenCalledTimes(9);
  expect(app.count("linked-add")).toBe(0);
  expect(app.count("seed-start")).toBe(0);
  expect(app.receipt(command).outcome).toBeUndefined();
  await app.assertPlayback();
  const incidents=await activity();
  expect(JSON.stringify(incidents)).not.toContain("private");
  expect(incidents).toContainEqual(expect.objectContaining({
    code:"reuse-metainfo",href:"/movies/"+fixtureMovie.tmdbId,
    detail:expect.stringContaining(fault==="http" ? "HTTP 401" : "torrent metadata from Mirror"),
  }));
  expect(f.repo.operations.retryFailed("reuse",id)).toBe(true);
  expect((await activity()).some(row=>row.code==="reuse-metainfo")).toBe(false);
},30000);

test("substituting a symlink for a published source blocks reuse before contacting the tracker", async()=>{
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  await fs.rename(app.canonical,app.canonical+".old");
  await fs.symlink(app.canonical+".old",app.canonical);
  using ports=seedPorts(f);
  using metainfo=spyOn(offers,"fetchReleaseMetainfo").mockResolvedValue(release(f.root,mirror).meta);
  expect(await ports.tick()).toBe(true);
  expect(app.receipt(command).outcome).toMatchObject({kind:"skipped",reason:"cancelled"});
  expect(metainfo).not.toHaveBeenCalled();
  expect(app.count("linked-add")).toBe(0);
},30000);

test("a crash saving seed file ownership cannot expose a half-bound transfer or repeat the add", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  await app.run("crash-record-seed");
  const record=f.repo.crossSeed.optimisticRegistration(command.operationId)!;
  expect(f.repo.crossSeed.registrationOwner(record.ref)).toBe(command.operationId);
  expect(app.receipt(command).outcome).toBeUndefined();
  // The complete reservation is durable before asking the client to add.
  expect(app.sql("SELECT transfer_id, operation_id FROM lifecycle_seed_files WHERE operation_id IS NOT NULL"))
    .toEqual([["torrent:"+record.torrentId,command.operationId]]);

  await expect(app.submit({...command,operationId:randomUUID()})).rejects.toThrow("-32000");
  await app.run();
  expect(app.receipt(command).outcome).toMatchObject({kind:"seeding",torrentId:record.torrentId});
  expect(app.sql("SELECT operation_id FROM lifecycle_seed_files WHERE operation_id IS NOT NULL")).toEqual([[command.operationId]]);
  expect(app.subjects("linked-add")).toEqual([record.ref.nativeId]);
  expect(app.subjects("seed-start")).toEqual([record.ref.nativeId]);
  await app.assertPlayback();
},30000);

test("a defect confirmed during seed admission prevents resume of the registered layout", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const {client}=ports;
  const inspect=client.inspect.bind(client);
  let reported=false;
  client.inspect=async ref=>{
    const seen=await inspect(ref);
    if (!reported) {
      const source=f.repo.reuse.reuseTorrent(ref)!;
      f.repo.releaseHealth.recordConfirmedNuke({reportId:randomUUID(),sourceTorrentId:source.id,reason:"Bad copy"},f.user.id);
      reported=true;
    }
    return seen;
  };
  await expect(ports.tick()).rejects.toThrow("Blocked reuse");
  expect(reported).toBe(true);
  expect(app.subjects("linked-add")).toEqual([app.hash(mirror)]);
  expect(app.subjects("seed-start")).toEqual([]);
  expect((await app.daemon(mirror)).started).toBeFalsy();
  expect(app.receipt(command).outcome).toBeUndefined();
  await app.assertPlayback();
},30000);

test.each(["lost acknowledgement","changed client","revoked"])("isolated reuse: %s", async fault=>{
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  await app.run("crash-shared-reuse");
  const before=app.owner(command);
  expect(app.count("linked-add")).toBe(0);
  expect(app.count("file-list")).toBe(2);
  if (fault==="revoked") {
    expect(f.repo.operations.cancel(before.id)).toBe(true);
    await app.run();
    expect(app.count("linked-add")).toBe(0);
    expect(app.owner(command).status).toBe("cancelled");
  } else {
    using ports=seedPorts(f);
    if (fault==="changed client") {
      Object.assign(ports.client,{id:"transmission:"+randomUUID()});
      await expect(ports.tick()).rejects.toThrow("Changed seed binding");
      expect(app.count("linked-add")).toBe(0);
    } else {
      const submit=ports.client.ensureAdded.bind(ports.client);
      ports.client.ensureAdded=async input=>{
        expect(input.seedOnly).toBe(true);
        await submit(input);
        throw Error("Lost acknowledgement");
      };
      await expect(ports.tick()).rejects.toThrow("Lost acknowledgement");
      expect(app.count("linked-add")).toBe(1);
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[before.id]);
      expect(await ports.tick()).toBe(true);
      expect(app.receipt(command).outcome).toMatchObject({kind:"seeding",downloadedBytes:0});
      expect(app.owner(command).id).toBe(before.id);
      expect(app.count("linked-add")).toBe(1);
      expect(app.count("seed-start")).toBe(1);
    }
  }
  expect(app.count("file-list")).toBe(2);
  await app.assertPlayback();
},30000);

test.each(["cooldown","hold then cooldown","401 after cooldown"])("a busy tracker defers reuse without spending retries: %s", async fault=>{
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const responses: Error[]=[new MetainfoHttpError(429,60_000)];
  if (fault==="hold then cooldown") responses.unshift(new MetainfoHold(60_000));
  const urls:string[]=[];
  using request=spyOn(offers,"fetchReleaseMetainfo").mockImplementation(async offer=>{
    urls.push(offer.url);
    const error=responses.shift();
    if (error) throw error;
    if (fault==="401 after cooldown") throw new MetainfoHttpError(401,0);
    return release(f.root,mirror).meta;
  });
  const id=app.owner(command).id;
  const rotated="https://tracker.invalid/refreshed";
  const token=rpcToken(f.repo,"admin");
  while (responses.length) {
    const next=Date.now()+60_000;
    expect(await ports.tick()).toBe(true);
    const operation=app.owner(command);
    expect(operation).toMatchObject({failures:0,failure:null,lease:null});
    expect(operation.due_ms).toBeGreaterThanOrEqual(next);
    const {incidents}=await rpcContext(f.repo,token).execute(adminWebRouter.routes.ops,{});
    expect(incidents.some(row=>row.code==="reuse-metainfo" || row.code==="provider-cooldown")).toBe(false);
    expect(await ports.tick()).toBe(false);
    const saved=f.repo.releaseInbox.entries([command.releaseId!])[0]!;
    f.repo.releaseInbox.ingest("retained-"+mirror.provider,[{...saved.result,url:rotated}],new Date().toISOString());
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[id]);
  }
  if (fault==="401 after cooldown") {
    await expect(ports.tick()).rejects.toThrow("401");
    expect(app.owner(command)).toMatchObject({failures:1,failure:"podible:metainfo-http:401",lease:null});
    expect(app.count("linked-add")).toBe(0);
  } else {
    expect(await ports.tick()).toBe(true);
    expect(app.receipt(command).outcome?.kind).toBe("seeding");
  }
  expect(urls[0]).toContain(app.hash(mirror));
  expect(urls.slice(1)).toEqual(fault==="hold then cooldown" ? [rotated,rotated] : [rotated]);
  await app.assertPlayback();
},30000);

test("optimistic seed-only symlinks avoid CoW and recover a lost layout checkpoint without hashing", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const stage=layout.stageSeedLayout;
  let checkpoint: string | undefined;
  using interrupted=spyOn(layout,"stageSeedLayout").mockImplementation(async (...args)=>{
    const result=await stage(...args);
    if (result.kind!=="ready") throw Error("Missing layout");
    checkpoint=result.dataPath;
    throw Error("Lost layout checkpoint");
  });
  await expect(ports.tick()).rejects.toThrow("Lost layout checkpoint");
  expect(checkpoint).toBeString();
  const link=path.join(checkpoint!,mirror.path);
  expect((await fs.lstat(link)).isSymbolicLink()).toBe(true);
  expect(await fs.realpath(link)).toBe(app.canonical);
  expect(app.count("linked-add")).toBe(0);
  const requests=app.count("file-list");
  expect(requests).toBe(2);
  interrupted.mockRestore();
  f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[app.owner(command).id]);
  await app.run();
  expect(app.receipt(command).outcome).toMatchObject({kind:"seeding",downloadedBytes:0,verification:"assumed"});
  expect(app.count("file-list")).toBe(requests);
  expect((await app.daemon(mirror)).layout).toEqual([link]);
  expect(app.count("client-recheck")).toBe(0);
  expect(app.count("linked-add")).toBe(1);
  await app.assertPlayback();
},30000);

test("lost seed-only flags after resume still quiesce the exact owned symlink torrent", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const inspect=ports.client.inspect.bind(ports.client);
  let lostFlags=false;
  ports.client.inspect=async ref=>{
    const snapshot=await inspect(ref);
    if (snapshot.state==="seeding") {
      lostFlags=true;
      return {...snapshot,seedOnly:false};
    }
    return snapshot;
  };
  await expect(ports.tick()).rejects.toThrow("Unverified seed registration");
  expect(lostFlags).toBe(true);
  expect(app.receipt(command).outcome).toBeUndefined();
  expect(app.subjects("seed-start")).toEqual([app.hash(mirror)]);
  expect(app.subjects("client-paused")).toEqual([app.hash(mirror)]);
  const daemon=await app.daemon(mirror);
  expect(daemon.started).toBe(false);
  expect(await fs.realpath(daemon.layout[0])).toBe(app.canonical);
  await app.assertPlayback();
},30000);

test("a lost seed start reply stops the registered torrent before retry", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const start=ports.client.resumeSeedOnly.bind(ports.client);
  ports.client.resumeSeedOnly=async (ref,guard)=>{
    await start(ref,guard);
    throw Error("Lost seed start reply");
  };
  await expect(ports.tick()).rejects.toThrow("Lost seed start reply");
  expect(app.subjects("seed-start")).toEqual([app.hash(mirror)]);
  expect(app.subjects("client-paused")).toEqual([app.hash(mirror)]);
  expect((await app.daemon(mirror)).started).toBe(false);
  expect(app.receipt(command).outcome).toBeUndefined();
  await app.assertPlayback();
},30000);

test("a protective pause refuses a replacement registration with the same hash and location", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const {client}=ports;
  const inspect=client.inspect.bind(client);
  client.inspect=async ref=>{
    const seen=await inspect(ref);
    return seen.state==="seeding" ? {...seen,seedOnly:false} : seen;
  };
  const stop=client.quiesce.bind(client);
  const replacement="b".repeat(64);
  client.quiesce=async (ref,guard)=>{
    const record=await app.daemon(mirror);
    await fs.writeFile(app.file(mirror),JSON.stringify({...record,registrationDigest:replacement}));
    await stop(ref,guard);
  };
  await expect(ports.tick()).rejects.toThrow("Unverified seed registration");
  expect(await app.daemon(mirror)).toMatchObject({registrationDigest:replacement,started:true});
  expect(app.count("client-paused")).toBe(0);
  expect(app.count("client-removed")).toBe(0);
  expect(app.receipt(command).outcome).toBeUndefined();
  await app.assertPlayback();
},30000);

test("a failed protective stop keeps the original binding for reconciliation", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const {client}=ports;
  const inspect=client.inspect.bind(client);
  const stop=client.quiesce.bind(client);
  client.inspect=async ref=>{
    const seen=await inspect(ref);
    return seen.state==="seeding" ? {...seen,seedOnly:false} : seen;
  };
  client.quiesce=async ()=>{throw Error("Stop unavailable");};
  await expect(ports.tick()).rejects.toThrow("Stop unavailable");
  const {id}=app.owner(command);
  const {registrationDigest}=await app.daemon(mirror);
  expect(f.repo.crossSeed.optimisticRegistration(command.operationId)?.registrationDigest).toBe(registrationDigest);
  expect(app.receipt(command).outcome).toBeUndefined();
  // The first inspection on recovery fails. Only the persisted identity
  // and the client's own last read can authorize a stop.
  client.quiesce=stop;
  let failed=false;
  client.inspect=async ref=>{
    if (!failed) { failed=true; throw Error("Lost reconciliation read"); }
    return inspect(ref);
  };
  f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[id]);
  await expect(ports.tick()).rejects.toThrow("Lost reconciliation read");
  expect(app.subjects("client-paused")).toEqual([app.hash(mirror)]);
  expect(await app.daemon(mirror)).toMatchObject({registrationDigest,started:false});
  expect(app.receipt(command).outcome).toBeUndefined();
  expect(app.count("linked-add")).toBe(1);
  expect(app.count("seed-start")).toBe(1);
  await app.assertPlayback();
},30000);

async function changedTail(f: Awaited<ReturnType<typeof library>>) {
  const app=await seedLibrary(f);
  const bytes=await fs.readFile(app.canonical);
  bytes[bytes.length-1]!^=1;
  await fs.writeFile(path.join(f.root,"tail.mkv"),bytes);
  const candidate={...mirror,file:"tail.mkv"};
  await app.present([original,candidate]);
  const command=app.input(candidate);
  await app.submit(command);
  await app.run();
  return {app,candidate,command};
}

test("tail differences do not trigger an up-front hash or repair of shared files", async () => {
  await using f=await library();
  const {app,candidate,command}=await changedTail(f);
  expect(app.receipt(command).outcome).toMatchObject({kind:"seeding",verification:"assumed",downloadedBytes:0});
  expect(app.subjects("linked-add")).toEqual([app.hash(candidate)]);
  expect(app.count("client-recheck")).toBe(0);
  expect(await fs.realpath((await app.daemon(candidate)).layout[0])).toBe(app.canonical);
  await app.assertPlayback();
},30000);

test("an RSS alias preserves the in-flight selected copy with the same hash", async () => {
  await using f=await library();
  const app=await seedLibrary(f,[{...mirror,visible:true}],"crash-shared-reuse");
  const [saved]=f.repo.crossSeed.receipts();
  expect(saved?.origin).toBe("acquisition-search");
  expect(saved?.command.selectionCopyId).toBeString();
  const copy=saved!.advertisedHash===app.hash(mirror) ? mirror : original;
  await presentFeed(f.root,"movie",[copy],"New tracker");
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  expect(f.repo.crossSeed.receipts()).toMatchObject([{
    command:saved!.command,origins:["acquisition-search","rss"],feedReleaseId:expect.any(Number),
    inventoryRevision:saved!.inventoryRevision,outcome:{kind:"seeding"},
  }]);
  expect(app.subjects("linked-add")).toEqual([app.hash(copy)]);
  expect(app.sql("SELECT id FROM operations WHERE kind='reuse'")).toEqual([["reuse:"+saved!.command.operationId]]);
  await app.assertPlayback();
},30000);

test("selection-discovered copies use the same verified executor without an RSS entry or duplicate jobs", async () => {
  await using f=await library();
  const app=await seedLibrary(f,[{...mirror,visible:true}]);
  const [receipt]=f.repo.crossSeed.receipts();
  expect(receipt).toMatchObject({origin:"acquisition-search",outcome:{kind:"seeding"}});
  expect(receipt!.command.releaseId).toBeUndefined();
  const copy=receipt!.command.selectionCopyId!;
  expect(copy).toBeString();
  expect(crossSeedOffer(forCrossSeedOffer(f.repo),receipt!.command).infoHash).toBe(receipt!.advertisedHash!);
  expect(()=>selectedCopyOffer(forSelectedCopyOffer(f.repo),{media:"tv",targetId:app.scope.targetId},copy)).toThrow("another target");
  await expect(app.submit({...receipt!.command,selectionCopyId:randomUUID()})).rejects.toThrow("-32000");
  expect(()=>crossSeedCommandSchema.parse({...receipt!.command,releaseId:1})).toThrow("exactly one");
  await app.run();
  expect(f.repo.crossSeed.receipts()).toHaveLength(1);
  expect(app.count("linked-add")).toBe(1);
  expect(app.count("search")).toBe(1);
  expect(app.sql("SELECT id FROM operations WHERE kind='reuse'")).toEqual([["reuse:"+receipt!.command.operationId]]);
  await app.assertPlayback();
},30000);

test("a later upgrade makes a previously ineligible retained copy reusable on the next scan", async () => {
  await using f=await library();
  const app=await scenario(f,"reuse-after-upgrade");
  const first={...original,title:"A Fixture Film 2024 WEB 720p",file:"small.mkv",path:"A Fixture Film 2024 WEB 720p.mkv"};
  await app.present([first,{...original,visible:false},mirror]);
  await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  await app.run("baseline");
  const publication=()=>app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'");
  const before=publication();
  expect(before).toHaveLength(1);
  const scope={media:"movie",targetId:Number(String(before[0]![0]).split(":")[1])};
  const releaseId=retain(f,mirror);
  const operationId=randomUUID();
  await expect(app.rpc("crossSeed.create",{scope,releaseId,operationId})).rejects.toThrow("-32000");
  expect(app.count("file-list")).toBe(1);
  expect(f.repo.crossSeed.receipts()).toEqual([]);

  await presentFeed(f.root,"movie",[original],original.provider!);
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  expect(publication()).not.toEqual(before);
  expect(app.count("accepted")).toBe(2);
  const after=publication();
  for (let n=0;n<2;n++) {
    await app.rpc("crossSeed.startBackfill",{requestId:randomUUID()});
    await app.run();
    expect(publication()).toEqual(after);
    expect(app.count("linked-add")).toBe(1);
    expect(f.repo.crossSeed.receipts()).toMatchObject([{
      advertisedHash:sourceRow(f.root,mirror).infoHash, outcome:{kind:"seeding"},
    }]);
  }
  expect(app.count("file-list")).toBe(3);
},30000);

test("cross-seed durable pipeline reuses renamed media without a full scan or changing library selection", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  const first=await app.submit(command);
  expect(await app.submit(command)).toEqual(first);
  await expect(app.submit({...command,policy:{...command.policy,maximumExtraBytes:2}})).rejects.toThrow("-32000");
  await app.run();
  const result=app.receipt(command);
  const bytes=(await fs.stat(app.canonical)).size;
  expect(result.outcome).toMatchObject({kind:"seeding",reusedBytes:bytes,downloadedBytes:0,totalBytes:bytes,
    verification:"assumed",accountingVersion:1,contentRepairBytes:0});
  expect(app.sql(`SELECT t.native_id,f.path FROM lifecycle_seed_files x
    JOIN lifecycle_transfers t ON x.transfer_id=t.id JOIN lifecycle_files f ON x.file_id=f.id
    WHERE x.operation_id IS NOT NULL`)).toEqual([[app.hash(mirror),path.relative(f.contentRoot,app.canonical)]]);
  expect(app.sql("PRAGMA foreign_key_check")).toEqual([]);
  expect(app.subjects("linked-add")).toEqual([app.hash(mirror)]);
  expect(app.subjects("seed-start")).toEqual([app.hash(mirror)]);
  expect(app.count("client-recheck")).toBe(0);
  const {ref}=await app.daemon(mirror);
  expect(f.repo.reuse.reuseTorrent(ref)?.ownership_tag).toBe("Podible Movies");
  expect(f.repo.crossSeed.registrationOwner(ref)).toBe(command.operationId);
  await app.assertPlayback();
},30000);

test("a missing transfer identity cannot authorize seed removal", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  await app.run();
  const {operationId}=command;
  const receipt=app.receipt(command);
  const seed=f.repo.crossSeed.optimisticRegistration(operationId)!;
  expect(f.repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(true);
  f.repo.crossSeed.markIncompatible(seed.ref.nativeId,seed.planId,"mismatch",operationId);
  f.db.exec("PRAGMA foreign_keys=OFF");
  expect(f.db.run("DELETE FROM lifecycle_transfers WHERE registration_id=?",[seed.torrentId]).changes).toBe(1);
  expect(f.repo.crossSeed.hasRegistration(receipt)).toBe(false);
  expect(f.repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
  expect(()=>f.repo.crossSeed.completeOptimisticRemoval(operationId)).toThrow("registry changed");
  expect(f.repo.crossSeed.registrationOwner(seed.ref)).toBe(operationId);
  expect(app.count("client-removed")).toBe(0);
},30000);

test("a 400 GiB reusable source is admitted without reading its payload; extra downloads remain bounded", async () => {
  const f = await fixture(), size = 400 * 1024 ** 3, pieceLength = 16 * 1024 ** 2;
  const open = fs.open.bind(fs);
  let guard: ReturnType<typeof spyOn> | undefined;
  try {
    await fs.chmod(f.canonical, 0o600); await fs.truncate(f.canonical, size);
    const file = f.repo.movies.version(f.version)!.files[0]!;
    f.db.query("UPDATE lifecycle_files SET size_bytes=? WHERE id='managed:' || ?").run(size, file.id);
    guard = spyOn(fs, "open").mockImplementation((async (...args: Parameters<typeof fs.open>) => {
      const handle = await open(...args);
      if (String(args[0]) === f.canonical) {
        handle.read = (() => { throw new Error("Planner read sparse payload"); }) as typeof handle.read;
        handle.readFile = (() => { throw new Error("Planner read sparse payload"); }) as typeof handle.readFile;
      }
      return handle;
    }) as typeof fs.open);
    const candidate = (missing = 0) => new Uint8Array(bencode.encode({ info: { name: "LargePack", "piece length": pieceLength,
      pieces: Buffer.alloc(Math.ceil((size + missing) / pieceLength) * 20),
      files: [{ path: ["movie.mkv"], length: size }, ...(missing ? [{ path: ["missing.mkv"], length: missing }] : [])] } }));
    const command = crossSeedCommandSchema.parse({ ...f.command, policy: { maximumExtraBytes: 512 * 1024 ** 2 } });
    expect(command.policy).toEqual({ version: 2, minimumReuseRatio: 0.8, maximumExtraBytes: 512 * 1024 ** 2 });
    const plan = await crossSeedPlan(forCrossSeedPlan(f.repo), f.repo.settings.ensureSettings(), command, candidate());
    expect(plan.status).toBe("verification-required");
    expect(plan.summary).toMatchObject({ totalBytes: size, likelyReuseBytes: size, missingFileBytes: 0, verifiedReuseBytes: 0 });
    const overBudget = await crossSeedPlan(forCrossSeedPlan(f.repo), f.repo.settings.ensureSettings(), command, candidate(1024 ** 3));
    expect(overBudget.status).toBe("rejected");
    expect(overBudget.reasons).toContain("Extra download exceeds policy budget");
    expect(f.db.query("SELECT COUNT(*) FROM lifecycle_seed_files").values()).toEqual([[0]]);
    expect((await fs.stat(f.canonical)).blocks * 512).toBeLessThan(1024 ** 2);
  } finally { guard?.mockRestore(); await f.cleanup(); }
});

test("retrying a size-rejected historical command preserves identity and refetches metainfo", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command={...app.input(mirror),policy:{version:1 as const,minimumReuseRatio:0.4,maximumExtraBytes:8,maximumCandidateBytes:1}};
  const oldHash=createHash("sha256").update(JSON.stringify(command)).digest("hex");
  expect(crossSeedCommandHash(command)).toBe(oldHash);
  await app.submit(command);
  using ports=seedPorts(f);
  using metainfo=spyOn(offers,"fetchReleaseMetainfo")
    .mockRejectedValueOnce(new Error("Reuse candidate exceeds policy bounds"))
    .mockResolvedValue(release(f.root,mirror).meta);
  await expect(ports.tick()).rejects.toThrow("Reuse candidate exceeds policy bounds");
  const owner=app.owner(command);
  expect(owner.failures).toBe(1);
  f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[owner.id]);
  expect(await ports.tick()).toBe(true);
  expect(app.receipt(command).outcome?.kind).toBe("seeding");
  expect(metainfo).toHaveBeenCalledTimes(2);
  await app.submit(command);
  await app.submit({...command,policy:{version:2,minimumReuseRatio:0.4,maximumExtraBytes:8}});
  expect(app.owner(command).id).toBe(owner.id);
  expect(app.receipt(command)).toMatchObject({commandHash:oldHash,command});
  expect(f.repo.crossSeed.receipts()).toHaveLength(1);
  await app.assertPlayback();
},30000);

test("a lost default-policy enqueue acknowledgement replays across versions without changing the stored command", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const {policy,...implicit}=app.input(mirror);
  const legacy={...implicit,policy:{...policy,version:1 as const,maximumCandidateBytes:100*1024**3}};
  await app.submit(legacy);
  const before=app.receipt(legacy);
  await app.rpc("crossSeed.create",implicit);
  expect(app.receipt(legacy)).toEqual(before);
  await expect(app.rpc("crossSeed.create",{...implicit,scope:{...implicit.scope,targetId:999}})).rejects.toThrow("-32000");
  await expect(app.rpc("crossSeed.create",{...implicit,policy:{maximumExtraBytes:1}})).rejects.toThrow("-32000");
  expect(app.receipt(legacy).command.policy).toEqual(legacy.policy);
  expect(f.repo.crossSeed.receipts()).toHaveLength(1);
},30000);

test("reuse does not snatch a release with an already-registered advertised identity", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const active={...original,provider:"NewTracker"};
  const command=app.input(active);
  const before=app.count("file-list");
  await expect(app.submit(command)).rejects.toThrow("-32000");
  await presentFeed(f.root,"movie",[active],active.provider);
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  expect(app.count("file-list")).toBe(before);
  expect(app.subjects("accepted")).toEqual([app.hash(original)]);
  expect(f.repo.crossSeed.receipts()).toHaveLength(0);
  await app.assertPlayback();
},30000);

test("reuse recognizes the same book and audio formats as canonical downloads", () => {
  for (const ext of ["FLAC", "opus", "mobi", "azw3", "nfo"]) {
    const candidate = reuseCandidate(bencode.encode({ info: { name: `example.${ext}`, length: 8,
      "piece length": 16384, pieces: Buffer.alloc(20) } }));
    expect(candidate.files[0]?.role).toBe(ext === "nfo" ? "sidecar" : "content");
  }
});

test("a manifest over 2000 files is evaluated and skipped when no members match", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const size=(await fs.stat(app.canonical)).size;
  await fs.writeFile(path.join(f.root,"tiny"),"x");
  await fs.writeFile(path.join(f.root,"remainder"),Buffer.alloc(size-2000));
  const large={...mirror,path:"LargeList",members:Array.from({length:2001},(_,i)=>({
    path:"file-"+i+".mkv",file:i===2000?"remainder":"tiny",
  }))};
  await app.present([original,large]);
  const command=app.input(large);
  await app.submit(command);
  await app.run();
  const outcome=app.receipt(command).outcome;
  expect(outcome?.kind).toBe("skipped");
  expect(outcome?.reason).not.toContain("limit");
  expect(app.count("file-list")).toBe(2);
  expect(app.owner(command).status).toBe("done");
  expect(app.count("linked-add")).toBe(0);
  await app.assertPlayback();
},30000);

test("missing sidecars do not silently cause a full client scan", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  await fs.writeFile(path.join(f.root,"tracker.nfo"),"!!");
  const withSidecar={...mirror,path:"Pack",members:[
    {path:"renamed.mkv",file:"video.mkv"},{path:"tracker.nfo",file:"tracker.nfo"},
  ]};
  await app.present([original,withSidecar]);
  const command=app.input(withSidecar);
  await app.submit(command);
  await app.run();
  expect(app.receipt(command).outcome).toMatchObject({kind:"skipped",reason:"protected"});
  expect(app.count("client-recheck")).toBe(0);
  expect(app.count("linked-add")).toBe(0);
  await app.assertPlayback();
},30000);

test("same-length tail mismatch removes only its incompatible registration when the client detects it", async () => {
  await using f=await library();
  const {app,candidate,command}=await changedTail(f);
  expect(app.receipt(command).outcome?.kind).toBe("seeding");
  await app.mismatch(candidate);
  using ports=seedPorts(f);
  await ports.collect();
  const {outcome}=app.receipt(command);
  expect(outcome?.kind).toBe("incompatible");
  expect(f.repo.crossSeed.isIncompatible(app.hash(candidate),outcome!.planId!)).toBe(true);
  expect(app.subjects("client-removed")).toEqual([app.hash(candidate)]);
  expect(app.sql("SELECT native_id FROM lifecycle_transfers")).toEqual([[app.hash(original)]]);
  expect(app.sql("SELECT count(*) FROM lifecycle_files")).toEqual([[1]]);
  await app.assertPlayback();
},30000);


test("a lost add checkpoint reconciles the same owned record and never repeats publication", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  await app.run("crash-linked-add");
  const before=f.repo.crossSeed.optimisticRegistration(command.operationId)!;
  expect(before.ref.nativeId).toBe(app.hash(mirror));
  expect(app.count("seed-start")).toBe(0);
  const target=app.owner(command).id;
  const state=lastDecision(f.db,target);
  expect(state?.last?.effects[0]?.action.kind).toBe("reuse-add");
  expect(descriptor(f.db,target)?.length).toBeGreaterThan(0);
  // The metadata came from an earlier observation than the interrupted add.
  // An upgraded installation must keep the same binding and descriptor.
  const snapshot=path.join(f.root,"interrupted-67.sqlite");
  previousDatabase(f.db,snapshot,67).close();
  {
    using upgraded=openDatabase(snapshot);
    expect(lastDecision(upgraded,target)?.last).toEqual(state!.last);
    expect(descriptor(upgraded,target)).toEqual(descriptor(f.db,target));
  }
  await fs.writeFile(path.join(f.root,"disable-trace"),"");
  f.db.exec("DROP TABLE engine_trace");
  await app.run();
  expect(app.sql("SELECT name FROM sqlite_schema WHERE name IN ('engine_trace','lifecycle_engine_events')")).toEqual([]);
  expect(lastDecision(f.db,target)).toBeUndefined();
  expect(descriptor(f.db,target)).toBeUndefined();
  expect(app.receipt(command).outcome).toMatchObject({kind:"seeding",torrentId:before.torrentId});
  expect(app.subjects("linked-add")).toEqual([app.hash(mirror)]);
  expect(app.subjects("seed-start")).toEqual([app.hash(mirror)]);
  expect(app.count("file-list")).toBe(2);
  expect(app.sql("SELECT count(*) FROM lifecycle_transfers WHERE registration_id IS NOT NULL")).toEqual([[2]]);
  await app.assertPlayback();
},30000);

test("a client-initiated bulk check is paused rather than allowed to scan the shared source", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const inspect=ports.client.inspect.bind(ports.client);
  let checking=false;
  ports.client.inspect=async ref=>{
    const seen=await inspect(ref);
    checking=true;
    return {...seen,state:"checking"};
  };
  await expect(ports.tick()).rejects.toThrow("Waiting for seed-only activation");
  expect(checking).toBe(true);
  expect(app.subjects("seed-start")).toEqual([]);
  expect(app.subjects("client-paused")).toEqual([app.hash(mirror)]);
  await app.assertPlayback();
},30000);

test("a warning from one tracker does not stop an otherwise active candidate", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const inspect=ports.client.inspect.bind(ports.client);
  let warned=false;
  ports.client.inspect=async ref=>{
    const seen=await inspect(ref);
    if (seen.state!=="seeding") return seen;
    warned=true;
    return {...seen,errorKind:"tracker",message:"One tracker unavailable"};
  };
  expect(await ports.tick()).toBe(true);
  expect(warned).toBe(true);
  expect(app.receipt(command).outcome?.kind).toBe("seeding");
  expect(app.count("client-paused")).toBe(0);
  await app.assertPlayback();
},30000);

test("a movie cannot authorize TV reuse for the same numeric ID, even with inventory", async () => {
  const f = await fixture();
  try {
    const movie = f.command.scope;
    const tv = { media: "tv" as const, targetId: movie.targetId };
    const inventory = spyOn(f.repo.crossSeed, "hasFiles").mockReturnValue(true);
    try {
      expect(activeItems(f.db,movie)).toHaveLength(1);
      expect(activeItems(f.db,tv)).toEqual([]);
    } finally { inventory.mockRestore(); }
  } finally { await f.cleanup(); }
});

test.each(["extra field", "invalid UUID", "foreign receipt"])("reuse refuses a mismatched durable command: %s", async fault => {
  const f = await fixture(true);
  try {
    const { command } = f;
    enqueueReuse(f.db,{ command, commandHash:seedCommandHash(command), createdAt:new Date().toISOString() });
    const id = "reuse:"+command.operationId;
    const operationId = fault === "invalid UUID" ? "invalid" : fault === "foreign receipt" ? randomUUID() : command.operationId;
    const payload = fault === "extra field" ? {operationId,action:"reuse"} : {operationId};
    expect(f.db.run("UPDATE operations SET input_json=? WHERE id=?", [JSON.stringify(payload),id]).changes).toBe(1);
    expect(reuseWork.accepts(f.repo.operations.get(id)!)).toBe(false);
    expect(f.db.query("SELECT COUNT(*) FROM lifecycle_seed_files").values()).toEqual([[0]]);
  } finally { await f.cleanup(); }
});

test("TV publication advances selection while same-target reuse proofs remain serialized and preserve their source", async () => {
  await using f=await library();
  const app=await scenario(f,"tv-concurrent-reuse");
  const title="A Work S02E01 WEB 720p";
  const show: Offering={media:"tv",provider:"East",title,path:title+".mkv",file:"small.mkv"};
  const backup={...show,path:title+" renamed.mkv",provider:"West",visible:false};
  const queued={...backup,path:title+" third.mkv",provider:"North"};
  const upgrade={...backup,title:"A Work S02E01 WEB 1080p",file:"video.mkv",
    path:"A Work S02E01 WEB 1080p.mkv",provider:"South"};
  await app.present([show,backup,queued,upgrade]);
  const {request}=await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[2]});
  await app.run("baseline");
  const publication=()=>app.sql(`SELECT p.item_id,p.version_id,c.path FROM lifecycle_publications p
    JOIN lifecycle_version_files f USING(item_id,version_id) JOIN lifecycle_files c ON c.id=f.file_id WHERE p.status='active'`);
  const before=publication();
  expect(before).toHaveLength(1);
  const {managedRoot,plexViewPath}=f.settings.tv;
  const originalFile=path.join(managedRoot,"objects",String(before[0]![2]));
  const submit=async (offer:Offering)=>{
    const command={operationId:randomUUID(),scope:{media:"tv",targetId:request.targetId},releaseId:retain(f,offer)};
    await app.rpc("crossSeed.create",command);
    return command.operationId;
  };
  const first=await submit(backup);
  const entered=Promise.withResolvers<void>(), resume=Promise.withResolvers<void>();
  const stage=layout.stageSeedLayout;
  using io=external(f.root,"finish");
  using gate=spyOn(layout,"stageSeedLayout").mockImplementation(async (...args)=>{
    entered.resolve();
    await resume.promise;
    return stage(...args);
  });
  const held=operationDispatcher(f.context)();
  let second:string;
  try {
    await Promise.race([entered.promise,held.then(()=>{throw Error("Expected a live reuse proof")})]);
    second=await submit(queued);
    // Another worker can receive the upgrade before the proof finishes.
    // Publication and the second proof must both respect the target lock.
    await presentFeed(f.root,"tv",[upgrade],upgrade.provider);
    await app.rpc("indexerFeeds.sync",{});
    await app.run();
    expect(f.repo.operations.get("reuse:"+first)?.status).toBe("running");
    expect(f.repo.operations.get("reuse:"+second)?.status).toBe("ready");
    expect(app.sql("SELECT reason FROM lifecycle_acquisitions WHERE status='open'")).toEqual([["upgrade"]]);
    expect(publication()).toEqual(before);
    expect(app.count("linked-add")).toBe(0);
  } finally {
    resume.resolve();
    await held;
  }
  await app.run();
  const after=publication();
  expect(after).toHaveLength(1);
  expect(after[0]![0]).toBe(before[0]![0]);
  expect(after[0]![1]).not.toBe(before[0]![1]);
  const view=calls(f.root).filter(c=>c.kind==="plex").at(-1)!.subject;
  const link=path.join(managedRoot,"views/plex/tv",path.relative(plexViewPath,view));
  expect(await fs.realpath(link)).toBe(path.join(managedRoot,"objects",String(after[0]![2])));
  expect(await fs.readFile(link)).toEqual(await fs.readFile(path.join(f.root,"video.mkv")));
  expect(f.repo.crossSeed.receipt(first)?.outcome?.kind).toBe("seeding");
  expect(f.repo.crossSeed.receipt(second)?.outcome?.kind).toBe("skipped");
  const record=f.repo.crossSeed.optimisticRegistration(first)!;
  expect(record.ref.nativeId).toBe(sourceRow(f.root,backup).infoHash!);
  expect(f.repo.crossSeed.registrationOwner(record.ref)).toBe(first);
  expect(calls(f.root).filter(c=>c.kind==="linked-add").map(c=>c.subject)).toEqual([record.ref.nativeId]);
  const daemon=await Bun.file(path.join(f.root,record.ref.nativeId+".json")).json();
  expect(await fs.realpath(daemon.layout[0])).toBe(originalFile);
  expect(await fs.readFile(originalFile)).toEqual(await fs.readFile(path.join(f.root,"small.mkv")));
},30000);

test("parallel targets with the same torrent hash cannot overwrite the winning add intent or owner", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const title="A Related Film 2024 1080p WEB";
  const related={...original,title,path:title+".mkv"};
  // Two independent catalog targets, each with its own authorized source.
  // The aliases advertise one identical torrent under two listing titles.
  const alias={...mirror,title,provider:"Alternate"};
  expect(app.hash(alias)).toBe(app.hash(mirror));
  await app.present([related,mirror,alias]);
  const {request}=await app.rpc("movies.request",{tmdbId:102});
  await app.run();
  expect(app.active()).toHaveLength(2);
  const first=app.input(mirror);
  const second={...app.input(alias),scope:{...first.scope,targetId:request.targetId}};
  expect(first.scope.targetId).not.toBe(second.scope.targetId);
  await app.submit(first);
  await app.submit(second);
  using ports=seedPorts(f);
  const beforeReserve=Promise.withResolvers<void>(), beforeAdd=Promise.withResolvers<void>();
  const originalStage=layout.stageSeedLayout;
  using stage=spyOn(layout,"stageSeedLayout").mockImplementation(async (...args)=>{
    await beforeReserve.promise;
    return originalStage(...args);
  });
  const submit=ports.client.ensureAdded.bind(ports.client);
  const entered=Promise.withResolvers<void>();
  const locations:DownloadLocation[]=[];
  ports.client.ensureAdded=async input=>{
    locations.push(structuredClone(input.location));
    entered.resolve();
    await beforeAdd.promise;
    return submit(input);
  };
  const capacity=reuseWork.concurrency;
  const running:Promise<boolean>[]=[];
  const ref={clientId:ports.client.id,nativeId:app.hash(mirror)};
  const owner=()=>f.repo.crossSeed.registrationOwner(ref);
  const location=()=>JSON.parse(f.repo.reuse.reuseTorrent(ref)!.location_json);
  let winner:string;
  try {
    // Exercise the independent registration lock even with two worker slots.
    reuseWork.concurrency=2;
    running.push(ports.tick(),ports.tick());
    const deadline=Date.now()+5000;
    while (app.sql(`SELECT target FROM engine_trace
      WHERE json_extract(decision,'$.effects[0].action.kind')='reuse-add'`).length!==2) {
      if (Date.now()>deadline) throw Error("Both targets must have authorized the add before either can reserve it");
      await Bun.sleep(10);
    }
    beforeReserve.resolve();
    await Promise.race([entered.promise,Promise.all(running).then(()=>{throw Error("Missing shared add")})]);
    winner=owner()!;
    expect([first.operationId,second.operationId]).toContain(winner);
    expect(locations).toEqual([location()]);
    expect(app.owner(first).status).toBe("running");
    expect(app.owner(second).status).toBe("running");
  } finally {
    beforeReserve.resolve();
    beforeAdd.resolve();
    reuseWork.concurrency=capacity;
    await Promise.all(running);
  }
  expect(owner()).toBe(winner);
  expect(locations).toEqual([location()]);
  expect(app.subjects("linked-add")).toEqual([ref.nativeId]);
  expect(app.subjects("seed-start")).toEqual([ref.nativeId]);
  const winningTarget=winner===first.operationId ? first.scope.targetId : second.scope.targetId;
  const bound=f.db.query(`SELECT c.path FROM lifecycle_publications p
    JOIN lifecycle_version_files v USING(item_id,version_id) JOIN lifecycle_files c ON c.id=v.file_id
    WHERE p.status='active' AND p.item_id=?`).values("movie:"+winningTarget);
  expect(bound).toHaveLength(1);
  expect(await fs.realpath((await app.daemon(mirror)).layout[0])).toBe(path.join(f.contentRoot,String(bound[0]![0])));
  for (const command of [first,second]) {
    expect(app.owner(command).status).toBe("done");
    expect(app.receipt(command).outcome).toMatchObject(command.operationId===winner
      ? {kind:"seeding"} : {kind:"skipped",reason:"conflict"});
  }
},30000);

test("unsupported read-only staging skips reuse without falling back to a full copy", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  using unavailable=spyOn(layout,"stageSeedLayout").mockResolvedValue({kind:"unsupported",reason:"Read-only staging unavailable"});
  expect(await ports.tick()).toBe(true);
  expect(unavailable).toHaveBeenCalledTimes(1);
  expect(app.receipt(command).outcome?.kind).toBe("skipped");
  expect(app.count("add-request")).toBe(1);
  expect(app.count("client-recheck")).toBe(0);
  await app.assertPlayback();
},30000);

test("eviction fencing and immutable inbox identity reject commands without starting torrents", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await expect(app.submit({...command,releaseId:9999})).rejects.toThrow("-32000");
  const key={namespace:"movie-target" as const,id:String(app.scope.targetId)};
  const intent=f.repo.retention.get(key)!;
  f.repo.retention.evict(key,{expectedRevision:intent.revision,reason:"fixture"});
  await expect(app.submit(command)).rejects.toThrow("-32000");
  expect(f.repo.crossSeed.receipts()).toHaveLength(0);
  expect(app.count("linked-add")).toBe(0);
},30000);

test("reuse RPC is admin-only, accepts only retained release IDs, and reads status without effects", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  for (const method of ["crossSeed.create","crossSeed.preview","crossSeed.status","crossSeed.reportNuked"]) {
    const response=await app.serve(new Request("https://podible.invalid/rpc",{method:"POST",
      headers:{"content-type":"application/json"},body:JSON.stringify({jsonrpc:"2.0",id:1,method,params:{}})}));
    expect(await response.json()).toMatchObject({error:{code:-32001}});
    await expect(app.rpc(method,{},1)).rejects.toThrow("-32003");
  }
  await expect(app.rpc("crossSeed.create",{...command,url:"https://arbitrary.invalid/torrent"})).rejects.toThrow("-32602");
  const first=await app.submit(command);
  expect(first.jobId).toBeUndefined();
  expect(first.command.operationId).toBe(command.operationId);
  expect(await app.submit(command)).toEqual(first);
  const before=app.sql("SELECT total_changes()");
  const result=await app.rpc("crossSeed.status",{operationId:command.operationId});
  expect(result.operations).toEqual([first]);
  expect(JSON.stringify(result)).not.toContain("tracker.invalid");
  expect(app.sql("SELECT total_changes()")).toEqual(before);
  expect(app.count("linked-add")).toBe(0);
  await app.assertPlayback();
},30000);

test("TV reuse reads its own canonical pool and leaves episode publication unchanged", async () => {
  await using f=await library();
  const app=await scenario(f,"tv-reuse");
  const title="A Work S02E01 1080p WEB";
  const show: Offering={media:"tv",provider:"East",title,path:title+".mkv",file:"video.mkv"};
  const other={...show,path:title+" renamed.mkv",provider:"West",visible:false};
  await app.present([show,other]);
  const {request}=await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[2]});
  await app.run();
  const publication=()=>app.sql(`SELECT p.item_id,p.version_id,c.path FROM lifecycle_publications p
    JOIN lifecycle_version_files f USING(item_id,version_id) JOIN lifecycle_files c ON c.id=f.file_id WHERE p.status='active'`);
  const before=publication();
  expect(before).toHaveLength(1);
  const command={operationId:randomUUID(),scope:{media:"tv",targetId:request.targetId},releaseId:retain(f,other)};
  await app.rpc("crossSeed.create",command);
  await app.run();
  expect(f.repo.crossSeed.receipt(command.operationId)?.outcome?.kind).toBe("seeding");
  const hash=sourceRow(f.root,other).infoHash;
  const daemon=await Bun.file(path.join(f.root,hash+".json")).json();
  expect(await fs.realpath(daemon.layout[0])).toBe(path.join(f.settings.tv.managedRoot,"objects",String(before[0]![2])));
  expect(publication()).toEqual(before);
  expect(app.count("linked-add")).toBe(1);
  expect(app.count("plex")).toBe(1);
},30000);

test("retry after cleanup resumes the live record instead of trusting a cached start or completion", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  const inspect=ports.client.inspect.bind(ports.client);
  let failed=false;
  ports.client.inspect=async ref=>{
    const snapshot=await inspect(ref);
    if (snapshot.state==="seeding" && !failed) {
      failed=true;
      throw Error("Transient observation failure after start");
    }
    return snapshot;
  };
  await expect(ports.tick()).rejects.toThrow("Transient observation failure after start");
  const {id}=app.owner(command);
  expect(app.receipt(command).outcome).toBeUndefined();
  const {ref}=await app.daemon(mirror);
  expect((await inspect(ref)).state).toBe("inactive");
  expect(app.subjects("client-paused")).toEqual([app.hash(mirror)]);
  f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[id]);
  expect(await ports.tick()).toBe(true);
  expect(app.receipt(command).outcome?.kind).toBe("seeding");
  expect(app.owner(command).id).toBe(id);
  expect(app.subjects("seed-start")).toEqual([app.hash(mirror),app.hash(mirror)]);
  expect(app.count("linked-add")).toBe(1);
  expect((await inspect(ref)).state).toBe("seeding");
  await app.assertPlayback();
},30000);

test("another reuse command cannot recheck or relocate an already registered seed", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  await app.run();
  const live=await app.daemon(mirror);
  expect(live.started).toBe(true);
  await expect(app.submit({...command,operationId:randomUUID()})).rejects.toThrow("-32000");
  await app.run();
  expect(await app.daemon(mirror)).toEqual(live);
  expect(app.count("client-recheck")).toBe(0);
  expect(app.count("seed-start")).toBe(1);
  expect(app.count("linked-add")).toBe(1);
  expect(app.count("file-list")).toBe(2);
  expect(f.repo.crossSeed.registrationOwner(live.ref)).toBe(command.operationId);
  await app.assertPlayback();
},30000);

test("an old operation receipt does not permanently own a registry identity after record retirement", async () => {
  await using f=await library();
  const app=await seedLibrary(f);
  const initial=app.input(mirror);
  await app.submit(initial);
  await app.run();
  const {ref}=await app.daemon(mirror);
  const retired=f.repo.reuse.reuseTorrent(ref)!;
  f.db.transaction(()=>{
    new InventoryStore(f.db).retractSeed(retired.transfer_id,initial.operationId);
    expect(f.db.run("DELETE FROM lifecycle_transfers WHERE registration_id=?",[retired.id]).changes).toBe(1);
  })();
  const operationId=randomUUID(), otherId=randomUUID();
  for (const id of [operationId,otherId]) {
    const command={...initial,operationId:id};
    enqueueReuse(f.db,{command,commandHash:seedCommandHash(command),createdAt:new Date().toISOString()});
  }
  f.repo.reuse.reserveReuseTorrent(ref,JSON.parse(retired.location_json),"fresh-retained-offer",app.scope,operationId);
  expect(f.repo.crossSeed.registrationOwner(ref)).toBe(operationId);
  expect(()=>f.repo.reuse.reserveReuseTorrent(ref,JSON.parse(retired.location_json),"other",app.scope,otherId)).toThrow("another operation");
  await app.assertPlayback();
},30000);
