import { claimOperation } from "../fixtures/operation-row";
import { expect, spyOn, test } from "bun:test";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { fixture } from "../fixtures/pressure";
import { film, mirror, original, retain, seedLibrary, seedPorts } from "../fixtures/seed-library";
import { presentFeed, release, type Offering } from "../architecture/lifecycle-client";
import { reuseWork } from "../../src/db/lifecycle/acquisition-schedule";
import { scenario } from "../architecture/lifecycle-library";
import { forCrossSeedPlan } from "../fixtures/inputs";
import { crossSeedPlan } from "../../src/media/cross-seed";
import { crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import * as offers from "../../src/media/offers";

test("restart reconciles a lost seed add before rejecting a newly confirmed bad release", async () => {
  await using f=await fixture();
  const app=await seedLibrary(f);
  const command=app.input(mirror);
  await app.submit(command);
  await app.run("crash-linked-add");
  const {operationId}=command;
  const before=f.repo.crossSeed.optimisticRegistration(operationId)!;
  expect(before.ref.nativeId).toBe(app.hash(mirror));
  const paused=await app.daemon(mirror);
  expect(paused).toMatchObject({ref:before.ref,location:before.location,seedOnly:true,optimistic:true});
  expect(paused.started).toBeFalsy();
  expect(f.repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(true);
  expect(app.subjects("seed-start")).toEqual([]);
  // The reservation predates the daemon call. A second tracker can still
  // report the same release while the original worker is down.
  const source=f.repo.transfers.reserve({...before.ref,clientId:"transmission:"+crypto.randomUUID()},
    before.location,app.receipt(command).offerKey!,{ownership_tag:"Podible Movies"});
  f.repo.releaseHealth.recordConfirmedNuke({reportId:crypto.randomUUID(),sourceTorrentId:source.id,reason:"Bad copy"},f.user.id);
  await app.run();
  expect(app.owner(command).status).toBe("done");
  expect(app.receipt(command).outcome?.kind).toBe("skipped");
  expect(app.subjects("seed-start")).toEqual([]);
  expect(app.subjects("linked-add")).toEqual([app.hash(mirror)]);
  expect(app.count("file-list")).toBe(2);
  expect(await app.daemon(mirror)).toEqual(paused);
  expect(f.repo.crossSeed.registrationOwner(paused.ref)).toBe(operationId);
  expect(f.repo.reuse.reuseTorrent(paused.ref)?.id).toBe(before.torrentId);
  expect(f.db.query("SELECT COUNT(*) FROM engine_trace WHERE target=? AND decision->>'$.effects[0].action.kind'='reuse-reconcile'")
    .values("reuse:"+operationId)).toEqual([[1]]);
  expect(f.repo.crossSeed.optimisticRegistration(operationId)?.torrentId).toBe(before.torrentId);
  expect(before.torrentId).not.toBe(source.id);
  await app.assertPlayback();
},30000);

test("saved search, RSS and rescan share one live add in either order", async () => {
  for (const reverse of [false,true]) {
    await using f=await fixture();
    const alternative={...mirror,visible:true};
    const app=await seedLibrary(f,[alternative],"crash-linked-add");
    const [saved]=f.repo.crossSeed.receipts();
    expect(saved?.origin).toBe("acquisition-search");
    // The add reached the client, but the worker lost the reply. Keep
    // recovery leased while both competing discovery routes run.
    const lease=claimOperation(f.repo.operations, reuseWork.kind, { ...reuseWork, id: "reuse:"+saved!.command.operationId });
    expect(lease).not.toBeNull();
    expect(saved!.outcome).toBeUndefined();
    const selected=saved!.advertisedHash===app.hash(mirror) ? alternative : original;
    const sync=async()=>{
      await presentFeed(f.root,"movie",[selected],selected.provider!);
      await app.rpc("indexerFeeds.sync",{});
      await app.run();
    };
    const scan=async()=>{
      const input={requestId:crypto.randomUUID()};
      await app.rpc("crossSeed.startBackfill",input);
      await app.run();
      expect(await app.rpc("crossSeed.backfillStatus",input)).toMatchObject({status:"completed",queued:0,scanned:1});
    };
    for(const ingest of reverse?[scan,sync]:[sync,scan]) await ingest();
    await scan();
    expect(app.count("seed-start")).toBe(0);
    expect(f.repo.crossSeed.receipts()).toHaveLength(1);
    expect(f.repo.crossSeed.receipts()[0]!.outcome).toBeUndefined();
    f.repo.operations.advance(lease!,()=>({to:"ready",stage:lease!.stage}));
    await app.run();
    const receipts=f.repo.crossSeed.receipts();
    expect(receipts).toHaveLength(1);
    expect(receipts[0]!.command).toEqual(saved!.command);
    expect(receipts[0]!.origins).toEqual(expect.arrayContaining(["acquisition-search","rss","backfill-search"]));
    expect(receipts[0]!.outcome?.kind).toBe("seeding");
    expect(app.subjects("linked-add")).toEqual([app.hash(selected)]);
    expect(app.subjects("seed-start")).toEqual([app.hash(selected)]);
    expect(app.count("file-list")).toBe(2);
    await app.assertPlayback();
  }
},45000);

test("a changed torrent behind a discovery link never replaces the selected offer", async () => {
  await using f=await fixture();
  const impostor=film("Impostor");
  const app=await seedLibrary(f,[mirror,impostor]);
  const command=app.input(mirror);
  await app.submit(command);
  using ports=seedPorts(f);
  using alternate=spyOn(offers,"fetchReleaseMetainfo").mockResolvedValue(release(f.root,impostor).meta);
  expect(await ports.tick()).toBe(true);
  expect(alternate).toHaveBeenCalledTimes(1);
  expect(app.receipt(command)).toMatchObject({command,advertisedHash:app.hash(mirror),
    outcome:{kind:"skipped",reason:"conflict"}});
  expect(app.count("add-request")).toBe(1);
  await app.assertPlayback();
},30000);

test("ambiguous renamed files are skipped with a reason instead of reading both", async () => {
  await using f=await fixture();
  const app=await scenario(f,"ambiguous-pair");
  const title="A Work S01E01-E02 1080p";
  const pair: Offering={media:"tv",title,path:title,file:"",provider:"North",
    members:["S01E01","S01E02"].map(code=>({path:"A Work "+code+" 1080p.mkv",file:"video.mkv"}))};
  const another={...pair,provider:"South",path:title+" renamed",visible:false,
    members:pair.members!.map((member,i)=>({...member,path:"renamed-"+i+".mkv"}))};
  await app.present([pair,another]);
  const {request}=await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]});
  await app.run();
  const before=app.active();
  expect(before).toHaveLength(2);
  expect(app.sql("SELECT COUNT(DISTINCT file_id) FROM lifecycle_version_files")).toEqual([[2]]);
  const command={operationId:crypto.randomUUID(),scope:{media:"tv",targetId:request.targetId},releaseId:retain(f,another)};
  const snatches=app.count("file-list");
  expect(request.targetId).toBeGreaterThan(0);
  expect(before.every(item=>String(item).startsWith("tv:"+request.targetId+":"))).toBe(true);
  await expect(app.rpc("crossSeed.create",command)).rejects.toThrow("-32000");
  await app.run();
  expect(app.count("file-list")).toBe(snatches);
  expect(f.repo.crossSeed.receipts()).toEqual([]);
  expect(app.count("add-request")).toBe(1);
  expect(app.count("client-recheck")).toBe(0);
  expect(app.active()).toEqual(before);
  // Admission can reject ambiguous sizes from the listing alone. Preview
  // must also explain the ambiguity against those same published files.
  const plan=await crossSeedPlan(forCrossSeedPlan(f.repo),f.settings,crossSeedCommandSchema.parse(command),release(f.root,another).meta);
  expect(plan.status).toBe("rejected");
  expect(plan.reasons).toContain("Several files have the same size and no unique name matches");
},30000);

test("a client mismatch removes one of two seeds without disturbing the other", async () => {
  await using f=await fixture();
  const other=film("South");
  const app=await seedLibrary(f,[mirror,other]);
  const first=app.input(mirror), second=app.input(other);
  for(const command of [first,second]) {
    await app.submit(command);
    await app.run();
    expect(app.receipt(command).outcome?.kind).toBe("seeding");
  }
  const links=()=>app.sql("SELECT transfer_id,file_id FROM lifecycle_seed_files WHERE operation_id IS NOT NULL");
  expect(links()).toHaveLength(2);
  expect(new Set(links().map(row=>row[1])).size).toBe(1);
  await app.mismatch(other);
  using ports=seedPorts(f);
  await ports.collect();
  expect(links()).toHaveLength(1);
  expect(app.receipt(second).outcome?.kind).toBe("incompatible");
  expect(f.repo.crossSeed.hasRegistration(app.receipt(first))).toBe(true);
  expect(app.subjects("client-removed")).toEqual([app.hash(other)]);
  expect(app.subjects("client-paused")).toEqual([app.hash(other)]);
  const intact=await app.daemon(mirror);
  expect(intact.started).toBe(true);
  expect(await readFile(intact.layout[0])).toEqual(await readFile(join(f.root,"video.mkv")));
  await app.assertPlayback();
},30000);
