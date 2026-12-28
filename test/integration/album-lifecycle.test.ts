import { fixture as libraryFixture } from "../fixtures/pressure";
import { albumUpgrade } from "../fixtures/album-upgrade";
import { albumRequest } from "../fixtures/album-family/lifecycle";
import { scenario } from "../architecture/lifecycle-library";
import { sourceRow } from "../architecture/lifecycle-client";
import { historicalItemFeed } from "../fixtures/historical-reuse";
import { forItemMatches } from "../fixtures/inputs";
import { ProviderFailure } from "@podible/application/providers";
import { tickJob } from "../fixtures/native-worker";
import { AttemptStore } from "@podible/lifecycle/store";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import type { Database } from "bun:sqlite";
import { application } from "../fixtures/application";
import { expect, spyOn, test } from "bun:test";
import * as downloads from "../../src/media/download-observation";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { TransmissionAdapter, TransmissionRpc } from "../../src/media/transmission-client";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { finalizedCanonicalObject } from "../../src/media/canonical-download";
import { testStores, type TestStores } from "../fixtures/stores";
import { mutexDiagnostics } from "../../src/runtime/keyed-mutex";
import { LostLease } from "../../src/runtime/lease";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

import { album, albumClients, workId, tracks, itemIds, day, offer, recentPage } from "../fixtures/album";

type Result = { requestId: string; acquisitionId: string | null };

function host(db: Database, {services,state,families}: ReturnType<typeof albumClients>) {
  expect(db.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
  const repo = testStores(db);
  const handler = createPodibleFetchHandler(repo.db, Date.now(), null, { families });
  const tick = operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), itemServices: services,
    downloadNetworkAvailable:async () => state.online });

  async function rpc(user: string, action: string, params: object) {
    const response = await handler(new Request("http://localhost/rpc", {
      method: "POST",
      headers: { cookie: `podible_session=${user}`, "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "items." + action, params }),
    }));
    return await response.json() as { error?: { code: number; message: string }; result?: Result };
  }
  async function command(user: string, action = "request", params: object = album) {
    const { result, error } = await rpc(user, action, params);
    expect(error).toBeUndefined();
    expect(result?.requestId).toEqual(expect.any(String));
    if ("requestId" in params) expect(params.requestId).toBe(result!.requestId);
    const { requestId, acquisitionId } = result!;
    return { requestId, jobId: acquisitionId ? repo.jobs.acquisitionReceipt(acquisitionId) : null };
  }

  const operation = (jobId: number) => repo.operations.get(repo.jobs.getJobExecution(jobId)!.run_id)!;
  async function step(jobId: number) {
    db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(operation(jobId).id);
    expect(await tick()).toBe(true);
  }
  async function run(jobId: number) {
    expect(jobId).toEqual(expect.any(Number));
    for (let n = 0; n < 30 && repo.jobs.getJobStatus(jobId) !== "succeeded"; n++) await step(jobId);
    expect(repo.jobs.getJob(jobId)).toMatchObject({ status: "succeeded" });
  }
  function expectTracks(claims: number, active: string | null, staged: string | null = null) {
    expect(db.query(`SELECT i.id,
      (SELECT count(*) FROM lifecycle_demands d WHERE d.item_id=i.id AND withdrawn_at IS NULL) AS claims,
      (SELECT version_id FROM lifecycle_publications WHERE item_id=i.id AND status='active') AS active,
      (SELECT version_id FROM lifecycle_publications WHERE item_id=i.id AND status='staged') AS staged
      FROM lifecycle_items i WHERE work_id=? ORDER BY i.id`).all(workId))
      .toEqual(itemIds.map(id => ({ id, claims, active, staged })));
  }
  return { db, repo, services, rpc, command, operation, tick, step, run, expectTracks };
}

function fixture(storage: "fresh" | "converted" = "converted") {
  const root = mkdtempSync(join(tmpdir(), "album-lifecycle-"));
  const path = join(root, "app.sqlite");
  const clients = albumClients(root);
  const registration = clients.services.registrations.find(entry => entry.family === album.family);
  if (registration?.adapter !== "ordered") throw Error("Missing album registration");
  let db = application(path, storage);
  const app = host(db, clients);
  for (const username of ["first", "second"]) {
    const user = app.repo.identity.upsertUser({ provider: "local", providerUserId: username, username, isAdmin: false });
    app.repo.identity.createSession(user.id, hashSessionToken(username), null, "browser");
  }
  return {
    ...clients, app,
    restart() {
      db.close();
      db = openDatabase(path);
      return host(db, clients);
    },
    [Symbol.dispose]() {
      db.close();
      rmSync(root, { recursive: true, force: true });
    },
  };
}

test.each([0,2])("ordinary Transmission starts and seals a new album across restart (status %i)", async status => {
  using f = fixture("fresh");
  const {downloadRoot,contentRoot} = f.services.storage;
  const {nativeId:hash,clientId} = offer("original").transfer;
  const row = {hashString:hash,id:41,addedDate:100,downloadDir:"",labels:[] as string[],
    status:Number(status),leftUntilDone:4096,totalSize:4096,sizeWhenDone:4096,haveValid:0,haveUnchecked:0,
    rateDownload:0,error:0,errorString:"",files:[{name:"original.flac",length:4096}],fileStats:[{wanted:true}]};
  const starts:boolean[] = [];
  let adds = 0;
  const rpc = new TransmissionRpc({url:"http://fixture.invalid",username:"fixture",password:"fixture",
    fetcher:(async (_,init) => {
      const {method,arguments:args} = JSON.parse(init!.body as string);
      if (method === "torrent-get") {
        expect(args.ids).toEqual([hash]);
        return Response.json({result:"success",arguments:{torrents:adds ? [row] : []}});
      }
      if (method === "torrent-add") {
        expect(args.paused).toBe(true);
        expect(infoHashFromTorrentBytes(Buffer.from(args.metainfo,"base64"))).toBe(hash);
        row.downloadDir = args["download-dir"];
        row.labels = args.labels;
        adds++;
      } else if (method === "torrent-start") {
        starts.push(row.fileStats[0]!.wanted);
        row.status = starts.length === 1 ? 4 : 6;
      } else if (method === "torrent-set") {
        expect(args["files-unwanted"]).toEqual([0]);
        row.fileStats[0]!.wanted = false;
        row.labels = args.labels ?? row.labels;
      } else throw Error("Unexpected Transmission call: "+method);
      return Response.json({result:"success"});
    }) as typeof fetch});
  f.services.client = new TransmissionAdapter({clientId,roots:{items:downloadRoot},rpc,
    ownershipTag:"Podible Items",seedOnlyIntentDirectory:join(contentRoot,"intents")});
  const job = (await f.app.command("first")).jobId!;
  await f.app.step(job);
  expect(starts).toEqual([true]);
  expect(f.published.size).toBe(0);
  const member = join(row.downloadDir,"original.flac");
  writeFileSync(member,Buffer.alloc(4096,"original"));
  Object.assign(row,{status:0,leftUntilDone:0,haveValid:4096});
  row.files[0]!.name = "other.flac";
  await expect(f.restart().step(job)).rejects.toThrow("file layout differs from metainfo");
  expect(row.fileStats[0]!.wanted).toBe(true);
  expect(f.published.size).toBe(0);
  row.files[0]!.name = "original.flac";
  const submit = f.services.publish;
  f.services.publish = async () => { throw Error("publisher offline"); };
  await expect(f.restart().step(job)).rejects.toThrow("publisher offline");
  expect(starts).toEqual([true,false]);
  expect(row.labels).toContain("Podible Seed Only");
  f.services.publish = submit;
  await f.restart().run(job);
  expect(adds).toBe(1);
  const file = [...f.published.values()][0]![0]!.files[0]!;
  expect(await finalizedCanonicalObject(contentRoot,file.path)).toMatchObject({id:file.id,sizeBytes:4096});
  expect(readFileSync(file.path)).toEqual(Buffer.alloc(4096,"original"));
});

test("a matching daemon hash cannot repair lost database ownership before a paused start", async () => {
  using f = fixture("fresh");
  f.state.paused = true;
  const {inspect} = f.services.client;
  const job = (await f.app.command("first")).jobId!;
  f.services.client.inspect = async (...args) => {
    const snapshot = await inspect(...args);
    expect(snapshot.ref).toEqual({clientId:"fixture",nativeId:offer("original").transfer.nativeId});
    expect(f.app.db.run("UPDATE lifecycle_transfers SET offer_key='other' WHERE id='transfer:original'").changes).toBe(1);
    return snapshot;
  };
  await expect(f.app.step(job)).rejects.toThrow("Unverified transfer ownership");
  expect(f.resumes).toEqual([]);
  expect(f.published.size).toBe(0);
});

test.each(["replacement","lost reply","still writable"])("sealing a completed registration: %s", async fault => {
  using f = fixture("fresh");
  const job = (await f.app.command("first")).jobId!;
  const client = f.services.client;
  const seal = client.sealDownload!;
  client.sealDownload = async ref => {
    if (fault === "still writable") return;
    await seal(ref);
    if (fault === "lost reply") throw Error("seal interrupted");
    f.records.get("transfer:original")!.registrationDigest = "d".repeat(64);
  };
  await expect(f.app.step(job)).rejects.toThrow(fault === "lost reply" ? "seal interrupted" : "registration changed");
  expect(f.published.size).toBe(0);
  expect(f.app.db.query("SELECT id FROM lifecycle_files").all()).toEqual([]);
  if (fault !== "replacement") {
    client.sealDownload = seal;
    await f.restart().run(job);
    expect(f.registrations).toEqual(["original"]);
    expect(f.resumes).toEqual([]);
    expect(f.published.size).toBe(1);
  }
});

test("a client cannot substitute the library object for the assigned torrent member", async () => {
  using f = fixture("fresh");
  const {jobId} = await f.app.command("first");
  f.services.client.files = async () => [{index:0,path:f.disc("original").path}];
  await expect(f.app.run(jobId!)).rejects.toThrow("Client file mapping escaped its layout");
  expect(f.app.db.query("SELECT id FROM lifecycle_files").all()).toEqual([]);
  expect(f.published.size).toBe(0);
});

function expireGrace(db: Database, withdrawals: number) {
  const expired = new Date(Date.now() - 31 * day * 1000).toISOString();
  const result = db.query("UPDATE lifecycle_requests SET withdrawn_at=? WHERE withdrawn_at IS NOT NULL").run(expired);
  expect(result.changes).toBe(withdrawals);
}

test.each(["fresh", "converted"] as const)("two listeners share one acquisition across restart and cannot change each other’s requests (%s)", async storage => {
  using f = fixture(storage);
  const { rpc, command } = f.app;
  expect((await rpc("invalid", "request", album)).error?.code).toBe(-32001);
  expect((await rpc("first", "request", { ...album, family: "unknown" })).error?.message)
    .toContain("Unsupported");
  expect(f.app.db.query("SELECT id FROM lifecycle_requests").all()).toEqual([]);

  const first = await command("first");
  expect(await command("first")).toEqual(first);
  const second = await command("second");
  expect(second.requestId).not.toBe(first.requestId);
  expect(second.jobId).toBe(first.jobId);
  const owner = { requestId: first.requestId };
  for (const action of ["upgrade", "reuse", "withdraw"]) {
    expect((await rpc("second", action, owner)).error?.message).toContain("Active request not found");
  }
  f.app.expectTracks(2, null);

  const app = f.restart();
  expect(await app.command("first")).toEqual(first);
  expect(await app.command("second")).toEqual(second);
  app.expectTracks(2, null);
  expect(app.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("a partial request cannot join a job whose other reservation was lost", async () => {
  using f = fixture("fresh");
  const first = await f.app.command("first");
  const {db,operation,rpc} = f.app;
  const before = operation(first.jobId!);
  db.run("UPDATE lifecycle_acquisition_items SET reserved=0 WHERE item_id=?", [tracks[1]!.id]);
  f.services.families[0]!.resolve = async () => ({workId,items:[tracks[0]!]});
  expect((await rpc("second","request",album)).error).toBeDefined();
  expect(operation(first.jobId!)).toEqual(before);
  f.app.expectTracks(1,null);
});

test.each(["album", "opening"])("album admission replaces effect-free failed discovery for %s", async scope => {
  using f = fixture();
  const first = await f.app.command("first");
  const job = first.jobId!;
  f.app.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [job]);
  const discover = f.services.discover;
  f.services.discover = async () => { throw new Error("Search unavailable"); };
  await expect(f.app.step(job)).rejects.toThrow("Search unavailable");
  expect(f.app.operation(job)).toMatchObject({ stage: "discover", status: "failed" });
  const app = f.restart();
  f.services.discover = discover;
  const family = f.services.families[0]!, resolve = family.resolve;
  if (scope === "opening") family.resolve = async () => ({ workId, items: [tracks[0]!] });
  const replacement = (await app.command("second")).jobId!;
  expect(replacement).not.toBe(job);
  expect(app.repo.jobs.getJobStatus(job)).toBe("failed");
  const reservations = () => app.db.query(`SELECT m.item_id,j.receipt FROM lifecycle_acquisition_items m
    JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id JOIN operations j ON j.id='acquisition:'||a.id
    WHERE a.status='open' AND m.reserved=1 ORDER BY m.item_id`).values();
  expect(reservations()).toEqual(itemIds.map(id => [id, scope === "opening" && id === tracks[1]!.id ? job : replacement]));
  await app.run(replacement);
  if (scope === "opening") {
    family.resolve = resolve;
    const remaining = (await app.command("first")).jobId!;
    expect(reservations()).toEqual([[tracks[1]!.id, remaining]]);
    await app.run(remaining);
  }
  expect(reservations()).toEqual([]);
  expect(app.db.query("SELECT status FROM lifecycle_acquisitions WHERE id=(SELECT input_json->>'$.acquisitionId' FROM operations WHERE receipt=?)")
    .values(job)).toEqual([["finished"]]);
});

test.each(["fresh","converted"] as const)("only the last withdrawal settles a lost album registration reply after restart (%s)", async storage => {
  using f = fixture(storage);
  const first = await f.app.command("first");
  const second = await f.app.command("second");
  const job = first.jobId!;
  expect(second.jobId).toBe(job);
  const failed = storage === "converted";
  if (failed) f.app.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?",[job]);
  f.state.interrupt = true;
  await expect(f.app.step(job)).rejects.toThrow("Lost register response");
  const {id,state_json} = f.app.operation(job);
  const before = f.restart();
  const ref = {clientId:"fixture",infoHash:offer("original").transfer.nativeId};
  expect(before.repo.registrations.state(ref).users).toHaveLength(1);
  const sibling = crypto.randomUUID();
  const token = before.repo.jobs.transaction(()=>before.repo.registrations.admit(ref,sibling));
  await before.command("first","withdraw",{requestId:first.requestId});
  expect(before.operation(job)).toMatchObject({id,state_json,stage:"register",status:failed ? "failed" : "ready"});
  before.expectTracks(1,null);
  const retirement = await before.command("second","withdraw",{requestId:second.requestId});
  expect(before.operation(job)).toMatchObject({id,state_json,stage:"settle-add",status:"ready"});

  const app = f.restart();
  if (failed) f.records.clear();
  else f.records.get(offer("original").transfer.id)!.complete = false;
  await app.step(job);
  expect(app.repo.registrations.state(ref).users.map(user=>user.token)).toEqual([token]);
  app.repo.jobs.transaction(()=>app.repo.registrations.release(ref,token));
  expect(app.operation(job)).toMatchObject({id,status:"cancelled"});
  expect(app.repo.jobs.getJobStatus(job)).toBe("cancelled");
  expect(f.observations).toEqual(["original","original"]);
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(0);
  app.expectTracks(0,null);
  expect(app.db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["cancelled"]]);
  expect(app.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);
  expect(app.db.query("SELECT * FROM lifecycle_seed_files").all()).toEqual([]);
  expect(app.repo.itemJobs.retirement.candidates(workId)).toEqual([]);
  expireGrace(app.db,2);
  f.state.seedSeconds = 30 * day;
  await app.run(retirement.jobId!);
  expect(f.observations).toEqual(["original","original"]);
  expect(f.removals).toEqual([]);
});

test("returning demand can publish before a withdrawn registration settles", async () => {
  using f = fixture("fresh");
  const {command,run,step,operation} = f.app;
  const first = await command("first");
  f.state.interrupt = true;
  await expect(step(first.jobId!)).rejects.toThrow("Lost register response");
  await command("first","withdraw",{requestId:first.requestId});
  const next = await command("second");
  await run(next.jobId!);
  expect(f.published.size).toBe(1);
  await step(first.jobId!);
  expect(operation(first.jobId!).status).toBe("cancelled");
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(1);
});

test("an existing seed without a pending add cannot be claimed by a new request", async () => {
  using f = fixture("fresh");
  const first = await f.app.command("first");
  await f.app.run(first.jobId!);
  const job = (await f.app.command("first","reuse",{requestId:first.requestId})).jobId!;
  const ref = offer("mirror-a").transfer;
  const existing = {...f.records.get(offer("original").transfer.id)!,ref,seedOnly:true};
  f.records.set(ref.id,existing);
  await expect(f.app.step(job)).rejects.toThrow("Seed identity already in use");
  expect(f.registrations).toEqual(["original"]);
  expect(f.records.get(ref.id)).toBe(existing);
  expect(f.app.repo.crossSeed.registrationOwner(ref)).toBeNull();
  expect(f.app.db.query("SELECT count(*) FROM lifecycle_reuse_pending").values()).toEqual([[0]]);
});

test("an interrupted seed cannot replace its approved registration on restart", async () => {
  using f = fixture("fresh");
  const first = await f.app.command("first");
  await f.app.run(first.jobId!);
  const job = (await f.app.command("first","reuse",{requestId:first.requestId})).jobId!;
  f.services.metainfo = async () => { throw Error("Offline before registration"); };
  await expect(f.app.step(job)).rejects.toThrow("Offline before registration");
  const receipt = f.app.repo.crossSeed.seedReceipt(JSON.parse(f.app.repo.jobs.getJob(job)!.payload_json!).operationId)!;
  expect(receipt.jobId).toBe(job);
  expect(receipt.command).toMatchObject({offer:{transfer:{id:"transfer:mirror-a",nativeId:receipt.advertisedHash}}});
  expect(receipt.command.policy).toEqual({version:2,minimumReuseRatio:1,maximumExtraBytes:0});
  expect(() => f.app.repo.crossSeed.saveReceipt({...receipt,jobId:job+1})).toThrow("another command");
  expect(f.app.db.run("DELETE FROM lifecycle_reuse_operations WHERE job_id=?",[job]).changes).toBe(1);
  await expect(f.restart().run(job)).rejects.toThrow("Seed selection changed");
  expect(f.registrations).toEqual(["original"]);
});

test("a mismatch on first observation survives a lost removal reply without removing the source", async () => {
  using f = fixture("fresh");
  const {command,run,step,repo} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const id = offer("mirror-a").transfer.id;
  const {ensureAdded,removeRecord} = f.services.client;
  f.services.client.ensureAdded = async (...args) => {
    const ref = await ensureAdded(...args);
    f.records.get(id)!.integrityError = "piece-mismatch";
    return ref;
  };
  let removals = 0;
  f.services.client.removeRecord = async (...args) => {
    removals++;
    await removeRecord(...args);
    throw Error("Lost removal reply");
  };
  const job = (await command("first","reuse",{requestId:first.requestId})).jobId!;
  await expect(step(job)).rejects.toThrow("Lost removal reply");
  const plan = repo.crossSeed.optimisticRegistrations()[0]!;
  expect(plan.status).toBe("removing");
  const resumed = f.restart();
  await resumed.step(job);
  expect(resumed.repo.crossSeed.optimisticRegistration(plan.operationId)?.status).toBe("removed");
  expect(resumed.db.query("SELECT * FROM lifecycle_seed_files").all()).toEqual([]);
  expect(f.records.has(offer("original").transfer.id)).toBe(true);
  expect(removals).toBe(1);
  expect(f.registrations).toEqual(["original","mirror-a"]);
});

test("registered recent offers publish missing demand after an empty search without rediscovery",async ()=>{
  using f = fixture("fresh");
  const {repo,command,run,expectTracks} = f.app;
  f.services.discover = async ()=>[];
  const request = await command("first");
  await run(request.jobId!);
  expectTracks(1,null);
  f.services.discover = async ()=>{throw Error("Unexpected title search");};
  const sync = ()=>run(repo.jobs.schedule({type:"indexer_feed_sync"}).id);
  f.services.recent = async ()=>recentPage([offer("original")], "Unknown");
  await sync();
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(1);
  f.services.recent = async ()=>recentPage([offer("original"), offer("original")]);
  await sync();
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(1);
  const [match] = repo.jobs.listJobsByType("torrent_reuse_feed");
  expect(match).toBeDefined();
  await run(match!.id);
  const jobs = repo.jobs.listJobsByType("item_lifecycle");
  expect(jobs).toHaveLength(2);
  expect(repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(1);
  const next = jobs.find(job=>job.id!==request.jobId)!;
  expect(repo.db.query("SELECT source_job_id,job_id FROM release_considerations").values())
    .toEqual(itemIds.map(()=>[match!.id,next.id]));
  const resumed = f.restart();
  await resumed.run(next.id);
  await resumed.run(resumed.repo.jobs.schedule({type:"indexer_feed_sync"}).id);
  expect(resumed.repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(2);
  resumed.expectTracks(1,"version:"+JSON.parse(next.payload_json!).id);
  expect(f.registrations).toEqual(["original"]);
});

test("registered recent commits free items once, then resumes the busy sibling without another poll",async ()=>{
  using f = fixture("fresh");
  const {repo,command,run,db,step,operation} = f.app;
  f.services.discover = async ()=>[];
  const first = await command("first");
  await run(first.jobId!);
  f.services.families[0]!.resolve = async ()=>({workId,items:[tracks[0]!]});
  const busy = (await command("second")).jobId!;
  db.run("UPDATE operations SET due_ms=? WHERE id=?",[Date.now()+60_000,operation(busy).id]);
  f.services.recent = async ()=>recentPage([offer("original")]);
  await run(repo.jobs.schedule({type:"indexer_feed_sync"}).id);
  const match = repo.jobs.latestJobByType("torrent_reuse_feed")!;
  await step(match.id);
  expect(operation(match.id).status).toBe("waiting");
  const free = repo.jobs.latestJobByType("item_lifecycle")!;
  expect(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=?")
    .values(JSON.parse(free.payload_json!).id)).toEqual([[tracks[1]!.id]]);
  expect(db.query("SELECT source_job_id,job_id FROM release_considerations").values()).toEqual([[match.id,free.id]]);
  await step(match.id);
  expect(operation(match.id).status).toBe("waiting");
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(3);
  await run(busy);
  f.services.discover = async ()=>{throw Error("Unexpected title search");};
  f.services.recent = async ()=>{throw Error("Unexpected repoll");};
  const resumed = f.restart();
  await resumed.run(match.id);
  const sibling = resumed.repo.jobs.latestJobByType("item_lifecycle")!;
  expect(resumed.repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(4);
  expect(resumed.db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=?")
    .values(JSON.parse(sibling.payload_json!).id)).toEqual([[tracks[0]!.id]]);
  expect(resumed.db.query("SELECT source_job_id,job_id FROM release_considerations ORDER BY job_id").values())
    .toEqual([[match.id,free.id],[match.id,sibling.id]]);
  expect(JSON.parse(sibling.payload_json!).feed).toEqual(JSON.parse(free.payload_json!).feed);
});

test("registered recent rolls back the acquisition if consideration fails and deduplicates lost acknowledgement",async ()=>{
  using f = fixture("fresh");
  const {repo,command,run,db,step,operation} = f.app;
  f.services.discover = async ()=>[];
  await run((await command("first")).jobId!);
  const match = historicalItemFeed(forItemMatches(repo),f.services,workId,[offer("original")])!;
  db.run("CREATE TEMP TRIGGER reject_match BEFORE INSERT ON release_considerations BEGIN SELECT RAISE(ABORT,'receipt lost'); END");
  await expect(step(match.id)).rejects.toThrow("receipt lost");
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(1);
  expect(db.query("SELECT * FROM release_considerations").values()).toEqual([]);
  db.run("DROP TRIGGER reject_match");
  await run(match.id);
  const next = repo.jobs.latestJobByType("item_lifecycle")!;
  db.run("UPDATE operations SET status='ready',due_ms=0 WHERE id=?",[operation(match.id).id]);
  db.run("UPDATE operations SET due_ms=? WHERE id=?",[Date.now()+60_000,operation(next.id).id]);
  const resumed = f.restart();
  await resumed.step(match.id);
  expect(resumed.operation(match.id).status).toBe("done");
  expect(resumed.repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(2);
  expect(resumed.db.query("SELECT source_job_id,job_id FROM release_considerations").values())
    .toEqual(itemIds.map(()=>[match.id,next.id]));
});

test("registered recent retry follows the surviving shared item after requester withdrawal and restart",async ()=>{
  using f = fixture("fresh");
  const {repo,command,run,db,operation,step} = f.app;
  const first = await command("first");
  f.services.families[0]!.resolve = async ()=>({workId,items:[tracks[0]!]});
  expect((await command("second")).jobId).toBe(first.jobId);
  db.run("UPDATE operations SET due_ms=? WHERE id=?",[Date.now()+60_000,operation(first.jobId!).id]);
  f.services.recent = async ()=>recentPage([offer("original")]);
  await run(repo.jobs.schedule({type:"indexer_feed_sync"}).id);
  const [pending] = repo.jobs.listJobsByType("torrent_reuse_feed");
  await step(pending!.id);
  expect(operation(pending!.id).status).toBe("waiting");
  f.services.discover = async ()=>[];
  await run(first.jobId!);
  await command("first","withdraw",{requestId:first.requestId});
  f.services.discover = async ()=>{throw Error("Unexpected title search");};
  f.services.recent = async ()=>{throw Error("Unexpected repoll");};
  const resumed = f.restart();
  await resumed.run(pending!.id);
  expect(JSON.parse(pending!.payload_json!)).toEqual({
    family:album.family,workId,itemIds,releaseIds:[expect.any(Number)],
  });
  const jobs = resumed.repo.jobs.listJobsByType("item_lifecycle");
  expect(jobs).toHaveLength(2);
  const next = jobs.find(job=>job.id!==first.jobId)!;
  expect(resumed.db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=?")
    .values(JSON.parse(next.payload_json!).id)).toEqual([[tracks[0]!.id]]);
  await resumed.run(next.id);
  expect(resumed.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active'").values())
    .toEqual([[tracks[0]!.id]]);
  expect(f.registrations).toEqual(["original"]);
});

test("registered recent miss never widens discovery or displaces a busy writer",async ()=>{
  using f = fixture("fresh");
  const {repo,command,run} = f.app;
  const first = await command("first");
  const rows = [offer("remaster")];
  const second = await command("second");
  expect(second.jobId).toBe(first.jobId);
  historicalItemFeed(forItemMatches(repo),f.services,workId,rows);
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(1);
  const [pending] = repo.jobs.listJobsByType("torrent_reuse_feed");
  expect(pending).toBeDefined();
  f.app.db.run("UPDATE operations SET due_ms=? WHERE id=?",[Date.now()+60_000,f.app.operation(first.jobId!).id]);
  await f.app.step(pending!.id);
  expect(f.app.operation(pending!.id).status).toBe("waiting");
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(1);
  f.services.discover = async ()=>[];
  await run(first.jobId!);
  f.services.discover = async ()=>{throw Error("Unexpected title search");};
  await run(pending!.id);
  const miss = repo.jobs.listJobsByType("item_lifecycle").find(job=>job.id!==first.jobId)!;
  await run(miss.id);
  f.app.expectTracks(2,null);
  const [user,requestId] = first.requestId<second.requestId
    ? ["first",first.requestId] as const : ["second",second.requestId] as const;
  await command(user,"withdraw",{requestId});
  expect(historicalItemFeed(forItemMatches(repo),f.services,workId,rows)?.id).toBe(pending!.id);
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(2);
  expect(f.registrations).toEqual([]);
  f.app.expectTracks(1,null);
});

test("registered recent admission excludes suspended items and respects late withdrawal",async ()=>{
  using f = fixture("fresh");
  const {repo,command,run,db} = f.app;
  f.services.discover = async ()=>[];
  const first = await command("first");
  await run(first.jobId!);
  repo.retention.evict({namespace:"item",id:itemIds[0]!},{expectedRevision:0,reason:"Storage pressure"});
  const match = historicalItemFeed(forItemMatches(repo),f.services,workId,[offer("original")]);
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(1);
  await run(match!.id);
  const job = repo.jobs.listJobsByType("item_lifecycle").find(job=>job.id!==first.jobId)!;
  expect(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=?")
    .values(JSON.parse(job.payload_json!).id)).toEqual([[itemIds[1]!]]);
  await command("first","withdraw",{requestId:first.requestId});
  expect(repo.jobs.getJobStatus(job.id)).toBe("cancelled");
  expect(historicalItemFeed(forItemMatches(repo),f.services,workId,[offer("replacement")])).toBeUndefined();
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(2);
  expect(f.registrations).toEqual([]);
});

test("RPC and feed share one pinned seed job, even across a lost reply and policy change",async ()=>{
  using f = fixture("fresh");
  const {command,run,repo,db,step} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  let mirror:ReturnType<typeof offer> | undefined;
  const indexer = f.families.clients!.indexer;
  const discover = indexer.search;
  indexer.search = async scope=>{
    const rows = await discover(scope);
    mirror = rows.find(row=>row.release.externalId==="mirror-a");
    return rows;
  };
  const job = (await command("first","reuse",{requestId:first.requestId})).jobId!;
  const {operationId} = JSON.parse(repo.jobs.getJob(job)!.payload_json!);
  expect(db.query("SELECT acquisition_id IS NULL FROM operations WHERE receipt=?").values(job)).toEqual([[1]]);
  expect(db.query("SELECT id FROM lifecycle_acquisitions WHERE reason='reuse'").all()).toEqual([]);
  f.state.interrupt = true;
  await expect(step(job)).rejects.toThrow("Lost register response");
  const {clientId,nativeId} = mirror!.transfer;
  expect(repo.registrations.state({clientId,infoHash:nativeId}).users).toMatchObject([{operationId}]);
  const feed = historicalItemFeed(forItemMatches(repo),f.services,workId,[mirror!]);
  expect(feed).toBeDefined();
  await run(feed!.id);
  expect(repo.jobs.listJobsByType("torrent_reuse").map(row=>row.id)).toEqual([job]);
  expect(repo.crossSeed.seedReceipt(operationId)?.origins).toEqual(["acquisition-search","rss"]);
  f.state.mirror = "mirror-b";
  indexer.search = async ()=>{throw Error("No replacement search");};
  const resumed = f.restart();
  await resumed.run(job);
  expect(resumed.repo.registrations.state({clientId,infoHash:nativeId}).users).toEqual([]);
  expect(f.registrations).toEqual(["original","mirror-a"]);
  expect(resumed.db.query("SELECT operation_id,transfer_id,acquisition_id FROM lifecycle_seed_files").values())
    .toEqual([[operationId,mirror!.transfer.id,null]]);
});

async function monitor({repo,services}:ReturnType<typeof host>) {
  const job = repo.jobs.schedule({type:"torrent_stewardship_collect",maxAttempts:1});
  await tickJob({db: repo.db,getSettings:()=>repo.settings.ensureSettings(),itemServices:services,
    stewardshipAdapters:{connection:null,retirement:{daemon:null}}},job.id);
  expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
}

test("scheduled seed monitoring uses the approved file origin after restart", async () => {
  using f = fixture("fresh");
  const {command,run,repo} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const owner = {requestId:first.requestId};
  await run((await command("first","upgrade",owner)).jobId!);
  await run((await command("first","reuse",owner)).jobId!);
  const id = offer("mirror-a").transfer.id;
  expect(f.records.get(id)?.state).toBe("seeding");
  blockRelease(repo,"remaster");
  const resumed = f.restart();
  await monitor(resumed);
  expect(f.records.get(id)?.state).toBe("inactive");
  expect(f.records.has(offer("remaster").transfer.id)).toBe(true);
  expect(resumed.repo.crossSeed.optimisticRegistrations()[0]?.status).toBe("monitoring");
});

test("scheduled monitoring settles a lost mismatch removal after the acquisition finished", async () => {
  using f = fixture("fresh");
  const {command,run,repo} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const owner = {requestId:first.requestId};
  await run((await command("first","upgrade",owner)).jobId!);
  const job = (await command("first","reuse",owner)).jobId!;
  await run(job);
  const id = offer("mirror-a").transfer.id;
  const original = offer("remaster").transfer.id;
  const plan = repo.crossSeed.optimisticRegistrations()[0]!;
  expect(repo.crossSeed.ownsOptimisticRegistration(plan.operationId)).toBe(true);
  await monitor(f.app);
  expect(f.records.has(id)).toBe(true);
  f.records.get(id)!.integrityError = "piece-mismatch";
  const {quiesce,removeRecord,capabilities} = f.services.client;
  const digest = f.records.get(id)!.registrationDigest;
  capabilities.readOnlySeeding = false;
  await monitor(f.app);
  expect(f.records.get(id)?.state).toBe("seeding");
  expect(repo.crossSeed.optimisticRegistration(plan.operationId)?.status).toBe("monitoring");
  capabilities.readOnlySeeding = true;
  f.services.client.quiesce = async (...args) => {
    f.records.get(id)!.registrationDigest = "b".repeat(64);
    await quiesce(...args);
  };
  await monitor(f.app);
  expect(f.records.get(id)?.state).toBe("seeding");
  expect(repo.crossSeed.optimisticRegistration(plan.operationId)?.status).toBe("removing");
  f.services.client.quiesce = quiesce;
  await monitor(f.app);
  expect(f.records.get(id)?.state).toBe("seeding");
  f.records.get(id)!.registrationDigest = digest;
  let removals = 0;
  f.services.client.removeRecord = async (...args) => {
    await removeRecord(...args);
    removals++;
    throw Error("Removal reply lost");
  };
  await monitor(f.app);
  expect(removals).toBe(1);
  expect(repo.crossSeed.optimisticRegistration(plan.operationId)?.status).toBe("removing");
  const resumed = f.restart();
  await monitor(resumed);
  expect(resumed.repo.crossSeed.optimisticRegistration(plan.operationId)?.status).toBe("removed");
  expect(resumed.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(f.records.has(original)).toBe(true);
  expect(removals).toBe(1);
});

test.each(["before","during","unrelated"])("reuse checks the actual file source, not only the mirror: %s", async phase => {
  using f = fixture("fresh");
  const {command,run,repo,db} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const owner = {requestId:first.requestId};
  await run((await command("first","upgrade",owner)).jobId!);
  const job = (await command("first","reuse",owner)).jobId!;
  if (phase === "during") {
    const { ensureAdded } = f.services.client;
    f.services.client.ensureAdded = async (...args) => {
      const ref = await ensureAdded(...args);
      blockRelease(repo,"remaster");
      return ref;
    };
  } else blockRelease(repo,phase === "before" ? "remaster" : "original");
  if (phase === "unrelated") {
    await run(job);
    expect(f.registrations).toContain("mirror-a");
    return;
  }
  await expect(run(job)).rejects.toThrow("confirmed defective release");
  expect(f.registrations.includes("mirror-a")).toBe(phase === "during");
  expect(db.query("SELECT transfer_id,file_id,seeded_at IS NOT NULL FROM lifecycle_seed_files").values())
    .toEqual(phase === "during" ? [[offer("mirror-a").transfer.id,f.disc("remaster").id,0]] : []);
  await expect(f.restart().run(job)).rejects.toThrow("confirmed defective release");
  expect(f.registrations.filter(name=>name==="mirror-a")).toHaveLength(phase === "during" ? 1 : 0);
});

test("withdrawal fences in-flight reuse and settlement waits for the registration lock", async () => {
  using f = fixture("fresh");
  const {command,run,step,operation,db} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const owner = {requestId:first.requestId};
  const job = (await command("first","reuse",owner)).jobId!;
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const { ensureAdded } = f.services.client;
  f.services.client.ensureAdded = async (...args) => {
    entered.resolve();
    await release.promise;
    return ensureAdded(...args);
  };
  const pending = step(job);
  await entered.promise;
  await command("first","withdraw",owner);
  const settlement = host(db,f).step(job);
  try {
    await new Promise<void>(resolve => setImmediate(resolve));
    expect(mutexDiagnostics().some(lock => lock.kind === "registration" && lock.owner.runId === operation(job).id &&
      lock.waiting.some(waiter => waiter.runId === lock.owner.runId && waiter.stepName === "settle-add"))).toBe(true);
  } finally {
    release.resolve();
    await expect(pending).rejects.toBeInstanceOf(LostLease);
    await settlement;
  }
  expect(operation(job).status).toBe("cancelled");
  expect(db.query("SELECT count(*) FROM lifecycle_reuse_pending").values()).toEqual([[0]]);
  expect(db.query("SELECT count(*) FROM lifecycle_reuse_plans").values()).toEqual([[1]]);
  expect(f.registrations).toEqual(["original","mirror-a"]);
  expect(f.observations.slice(-2)).toEqual(["mirror-a","mirror-a"]);
  expect(db.query("SELECT transfer_id,file_id,seeded_at IS NOT NULL FROM lifecycle_seed_files").values())
    .toEqual([[offer("mirror-a").transfer.id,f.disc("original").id,0]]);
  expect(f.published.size).toBe(1);
});

test.each(["fresh","converted"] as const)("a completion signal racing an album read survives restart (%s)", async storage => {
  using f = fixture(storage);
  const {jobId} = await f.app.command("first");
  const observe = f.services.client.inspect;
  let delivered = false;
  f.services.client.inspect = async transfer => {
    const record = await observe(transfer);
    if (delivered) return record;
    expect(f.app.repo.operations.signalTransfers("torrent:other")).toBe(0);
    expect(f.app.repo.operations.signalTransfers("torrent:"+offer("original").transfer.nativeId)).toBe(1);
    delivered = true;
    return {...record,complete:false};
  };
  expect(await f.app.tick()).toBe(true);
  expect(delivered).toBe(true);
  expect(f.app.operation(jobId!)).toMatchObject({status:"waiting",stage:"observe-transfer",failures:0});
  expect(f.app.operation(jobId!).due_ms).toBeLessThanOrEqual(Date.now());
  const resumed = f.restart();
  expect(await resumed.tick()).toBe(true);
  expect(resumed.operation(jobId!).status).toBe("done");
  expect(f.registrations).toEqual(["original"]);
  // Absent before add, two observation turns, and the checks bracketing sealing.
  expect(f.observations).toEqual(["original","original","original","original","original"]);
  expect(f.published.size).toBe(1);
});

function blockRelease(repo: TestStores, name = "original") {
  const { nativeId } = offer(name).transfer;
  repo.settings.setJsonState("release-health:torrent:1", {
    version:1,status:"confirmed-nuked",
    source:{id:1,clientId:"fixture",nativeId,offerKey:""},
    reports:[{reportId:crypto.randomUUID(),reportedByUserId:1,reason:"Damaged",reportedAt:new Date().toISOString()}],
  });
}

const parts = ["part-1", "part-2"];

async function startMultipart(f: ReturnType<typeof fixture>, second: "lost" | "waiting" | "confirmed") {
  f.services.discover = async () => ["replacement", ...[...parts].reverse()].map(offer);
  f.probes.inventory = files => {
    if (files[0]?.id === f.disc("replacement").id) return;
    expect(files.map(file => file.id).sort()).toEqual(parts.map(name => f.disc(name).id).sort());
  };
  const { ensureAdded } = f.services.client;
  const keys = new Set<string>();
  f.services.client.ensureAdded = async input => {
    const hash = infoHashFromTorrentBytes(input.metainfo);
    expect(keys.has(hash)).toBe(false);
    keys.add(hash);
    const isSecond = hash === offer("part-2").transfer.nativeId;
    f.state.interrupt = isSecond && second === "lost";
    const ref = await ensureAdded(input);
    if (isSecond) Object.assign(f.records.get(offer("part-2").transfer.id)!,{complete:false,state:"downloading"});
    return ref;
  };
  const first = await f.app.command("first");
  const job = first.jobId!;
  if (second === "confirmed") {
    using interrupted = spyOn(downloads,"watchDownloads").mockRejectedValueOnce(Error("Stopped before observing"));
    await expect(f.app.step(job)).rejects.toThrow("Stopped before observing");
    expect(f.app.operation(job)).toMatchObject({stage:"register",failures:1});
  } else if (second === "lost") {
    await expect(f.app.step(job)).rejects.toThrow("Lost register response");
    expect(f.app.operation(job)).toMatchObject({ stage: "register", failures: 1 });
  } else {
    await f.app.step(job);
    const op = f.app.operation(job);
    expect(op).toMatchObject({ stage: "observe-transfer", status: "waiting" });
    expect(JSON.parse(op.state_json!).members.map((m:{nativeId:string}) => m.nativeId)).toEqual(parts.map(name => offer(name).transfer.nativeId));
  }
  expect(f.registrations).toEqual(parts);
  expect(f.records.has("transfer:part-2")).toBe(true);
  f.app.expectTracks(1, null);
  expect(f.published.size).toBe(0);
  f.services.discover = async () => { throw new Error("Unexpected rediscovery"); };
  f.observations.length = 0;
  return { job, requestId: first.requestId };
}

test("every part can wake the same writer during its first read, with no second snapshot", async () => {
  using f = fixture("fresh");
  const read = f.services.client.inspectGroup!;
  let reads = 0;
  f.services.client.inspectGroup = async transfers => {
    reads++;
    for (const id of parts) expect(f.app.repo.operations.signalTransfers("torrent:"+offer(id).transfer.nativeId)).toBe(1);
    return read(transfers);
  };
  const {job} = await startMultipart(f,"waiting");
  expect(reads).toBe(1);
  expect(f.app.operation(job).due_ms).toBeLessThanOrEqual(Date.now());
  Object.assign(f.records.get("transfer:part-2")!,{complete:true,state:"seeding"});
  f.services.client.inspectGroup = read;
  await f.restart().run(job);
  expect(f.registrations).toEqual(parts);
});

test("a changed sibling subscription stops the entire group before a read", async () => {
  using f = fixture("fresh");
  const {job} = await startMultipart(f,"waiting");
  f.app.db.run("UPDATE operations SET state_json=json_set(state_json,'$.members[1].nativeId','other') WHERE id=?",
    [f.app.operation(job).id]);
  await expect(f.restart().step(job)).rejects.toThrow("Transfer subscription changed identity");
  expect(f.observations).toEqual([]);
  expect(f.registrations).toEqual(parts);
});

test("a complete but checking transfer waits; storage failure retains the choice", async () => {
  using f = fixture("fresh");
  const {job} = await startMultipart(f,"waiting");
  const row = f.records.get("transfer:part-2")!;
  row.complete = true;
  row.state = "checking";
  await f.app.step(job);
  expect(f.app.operation(job).status).toBe("waiting");
  row.state = "seeding";
  row.errorKind = "storage";
  for (let day=0; day<5; day++) {
    row.observedAt = new Date(Date.parse(row.observedAt)+86_400_000).toISOString();
    const restarted = f.restart();
    await restarted.step(job);
    expect(restarted.operation(job)).toMatchObject({status:"waiting",failures:0});
    expect(f.registrations).toEqual(parts);
  }
  expect(f.published.size).toBe(0);
  row.errorKind = null;
  await f.restart().run(job);
  expect(f.registrations).toEqual(parts);
});

test("multipart album replaces a missing first registration once after losing the second add reply", async () => {
  using f = fixture();
  const { job } = await startMultipart(f, "lost");
  expect(f.records.delete("transfer:part-1")).toBe(true);
  const app = f.restart();
  await app.run(job);
  expect(f.observations[0]).toBe("part-2");
  expect(f.observations).toContain("part-1");
  expect(f.registrations).toEqual([...parts, "replacement"]);
  expect([...f.published.values()]).toEqual([itemIds.map(itemId => ({ itemId, files: [f.disc("replacement")] }))]);
  app.expectTracks(1, [...f.published.keys()][0]!);
  expect(app.db.query("SELECT transfer_id,file_id FROM lifecycle_transfer_files").values())
    .toEqual([["transfer:replacement", f.disc("replacement").id]]);
});

test.each(["intact", "member", "choice", "stop"] as const)("multipart rejection binds the missing second member across restart (%s)", async scenario => {
  using f = fixture();
  const { job } = await startMultipart(f, "waiting");
  expect(f.records.delete("transfer:part-2")).toBe(true);
  f.probes.recording = choice => {
    expect(choice[0]!.id).toBe("release:replacement");
    throw new Error("Interrupted before replacement");
  };
  const app = f.restart();
  await expect(app.step(job)).rejects.toThrow("Interrupted before replacement");
  expect(app.operation(job).stage).toBe("discover");
  expect(f.registrations).toEqual(parts);
  const { rankingId } = JSON.parse(app.operation(job).state_json!);
  const rows = app.db.query<{reference:string},[]>(`SELECT reference FROM lifecycle_events
    WHERE event='candidate-rejected' ORDER BY item_id`).all();
  expect(rows).toHaveLength(itemIds.length);
  for (const row of rows) expect(JSON.parse(row.reference)).toMatchObject({
    reason:"missing-transfer", action:"next", releaseId:"release:part-2", transferId:"transfer:part-2",
    position:0, choiceId:"choice:"+job+":0", part:1, rankingId,
  });
  delete f.probes.recording;
  f.observations.length = 0;
  if (scenario !== "intact") {
    const change = scenario === "stop" ? { action:"stop" } : scenario === "choice" ? { choiceId:"choice:"+job+":1" } :
      { part:0, releaseId:"release:part-1", transferId:"transfer:part-1" };
    expect(app.db.run(`UPDATE lifecycle_events SET reference=json_patch(reference,?)
      WHERE event='candidate-rejected'`,[JSON.stringify(change)]).changes).toBe(itemIds.length);
    await expect(f.restart().step(job)).rejects.toThrow("Mismatched selection checkpoint");
    expect(f.observations).toEqual([]);
    expect(f.registrations).toEqual(parts);
    expect(f.published.size).toBe(0);
    return;
  }
  const resumed = f.restart();
  await resumed.run(job);
  expect(f.registrations).toEqual([...parts,"replacement"]);
  expect(f.observations).toEqual(["replacement","replacement","replacement","replacement"]);
  resumed.expectTracks(1,[...f.published.keys()][0]!);
});

test("a block on the first member still reconciles the second member's lost add", async () => {
  using f = fixture();
  const { job } = await startMultipart(f, "lost");
  blockRelease(f.app.repo,"part-1");
  const app = f.restart();
  await app.run(job);
  expect(f.observations).toEqual(["part-2","replacement","replacement","replacement","replacement"]);
  expect(f.registrations).toEqual([...parts,"replacement"]);
  expect(app.db.query(`SELECT DISTINCT reference ->> '$.releaseId',reference ->> '$.transferId',
    reference ->> '$.part',reference ->> '$.action' FROM lifecycle_events WHERE event='candidate-rejected'`).values())
    .toEqual([["release:part-1","transfer:part-1",0,"next"]]);
});

test.each(parts)("multipart album replaces the whole choice once when %s is blocked during the second wait", async blocked => {
  using f = fixture("fresh");
  const { job, requestId } = await startMultipart(f, "waiting");
  const second = await f.app.command("second");
  expect(second.jobId).toBe(job);
  Object.assign(f.records.get("transfer:part-2")!,{complete:true,state:"seeding"});
  blockRelease(f.app.repo, blocked);
  const app = f.restart();
  await app.run(job);
  expect(f.registrations).toEqual([...parts, "replacement"]);
  expect([...f.published.values()]).toEqual([itemIds.map(itemId => ({ itemId, files: [f.disc("replacement")] }))]);
  app.expectTracks(2, [...f.published.keys()][0]!);
  expect(app.db.query(`SELECT item_id,reference ->> '$.reason',reference ->> '$.releaseId',reference ->> '$.transferId',
    reference ->> '$.position',reference ->> '$.part',reference ->> '$.choiceId' FROM lifecycle_events
    WHERE event='candidate-rejected' ORDER BY item_id`).values()).toEqual(itemIds.map(id =>
      [id, "blocked", "release:"+blocked, "transfer:"+blocked, 0, parts.indexOf(blocked), "choice:"+job+":0"]));
  expect(app.db.query("SELECT transfer_id,file_id FROM lifecycle_transfer_files").values())
    .toEqual([["transfer:replacement", f.disc("replacement").id]]);
  expect((await app.command("first", "withdraw", { requestId })).jobId).toBeNull();
  const retire = (await app.command("second", "withdraw", { requestId: second.requestId })).jobId!;
  expireGrace(app.db, 2);
  f.state.seedSeconds = 30 * day;
  await app.run(retire);
  expect(f.removals).toEqual(["replacement"]);
  expect([...f.records.keys()].sort()).toEqual(parts.map(name => offer(name).transfer.id));
});

test.each(["intact", "rewound"])("multipart album withdrawal settles only the pending second add (%s offset)", async offset => {
  using f = fixture();
  const { job, requestId } = await startMultipart(f, "lost");
  const retire = (await f.app.command("first", "withdraw", { requestId })).jobId!;
  const app = f.restart();
  expect(app.operation(job).stage).toBe("settle-add");
  if (offset === "rewound") {
    const { id, state_json } = app.operation(job);
    expect(JSON.parse(state_json!).part).toBe(1);
    // The first add uses an omitted offset, not an invalid numeric index.
    app.db.run("UPDATE operations SET state_json=json_remove(state_json,'$.part') WHERE id=?", [id]);
    await expect(app.step(job)).rejects.toThrow("Mismatched selection checkpoint");
    expect(app.operation(job)).toMatchObject({ id, stage: "settle-add", status: "ready" });
    expect(f.observations).toEqual([]);
    expect(f.registrations).toEqual(parts);
    app.db.run("UPDATE operations SET state_json=? WHERE id=?", [state_json, id]);
  }
  await app.step(job);
  expect(app.repo.jobs.getJobStatus(job)).toBe("cancelled");
  expect(f.observations).toEqual(["part-2"]);
  expect(f.registrations).toEqual(parts);
  app.expectTracks(0, null);
  expect(f.published.size).toBe(0);
  expect(app.repo.itemJobs.retirement.candidates(workId)).toEqual([]);
  expireGrace(app.db, 1);
  f.state.seedSeconds = 30 * day;
  await app.run(retire);
  expect(f.removals).toEqual([]);
});

test.each(["waiting","absent","conflict"] as const)("a blocked album resumes only from its original checkpoint (%s)", async scenario => {
  using f = fixture("fresh");
  f.services.discover = async () => ["original","remaster"].map(offer);
  const job = (await f.app.command("first")).jobId!;
  if (scenario === "absent") {
    f.state.interrupt = true;
    await expect(f.app.step(job)).rejects.toThrow("Lost register response");
    expect(f.app.operation(job).stage).toBe("register");
    f.records.clear();
  } else {
    const observe = f.services.client.inspect;
    f.services.client.inspect = async transfer => {
      const row = await observe(transfer);
      return { ...row,complete:false };
    };
    await f.app.step(job);
    expect(f.app.operation(job)).toMatchObject({stage:"observe-transfer",status:"waiting"});
    f.services.client.inspect = observe;
  }
  blockRelease(f.app.repo);
  f.services.discover = async () => { throw new Error("Unexpected rediscovery"); };
  f.observations.length = 0;
  const app = f.restart();
  if (scenario === "conflict") {
    app.db.run("UPDATE operations SET state_json=json_set(state_json,'$.members[0].clientId','other') WHERE id=?",[app.operation(job).id]);
    await expect(app.step(job)).rejects.toThrow("Transfer subscription changed identity");
    expect(app.operation(job).stage).toBe("observe-transfer");
    expect(app.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
    expect(f.observations).toEqual([]);
    expect(f.registrations).toEqual(["original"]);
    return;
  }
  await app.step(job);
  expect(app.operation(job)).toMatchObject({status:"done",failures:0});
  expect(f.observations).toEqual([...(scenario === "absent" ? ["original"] : []), ...Array(4).fill("remaster")]);
  expect(app.db.query(`SELECT item_id,reference ->> '$.releaseId',reference ->> '$.reason'
    FROM lifecycle_events WHERE event='candidate-rejected' ORDER BY item_id`).values())
    .toEqual(itemIds.map(id => [id,"release:original","blocked"]));
  await app.run(job);
  expect(f.registrations).toEqual(["original","remaster"]);
  expect([...f.published.values()]).toEqual([itemIds.map(itemId => ({itemId,files:[f.disc("remaster")]}))]);
});

test.each(["different","missing","unanimous-wrong","baseline"] as const)("a saved album ranking requires matching decisions on every track (%s)", async scenario => {
  using f = fixture();
  const job = (await f.app.command("first")).jobId!;
  f.state.interrupt = true;
  await expect(f.app.step(job)).rejects.toThrow("Lost register response");
  const {db} = f.app;
  if (scenario === "missing") {
    db.run("DELETE FROM lifecycle_events WHERE event='candidate-selected' AND item_id=?",[itemIds[1]!]);
  } else if (scenario === "baseline") {
    expect(db.run(`UPDATE lifecycle_events SET reference=json_set(reference,'$.baseline',?)
      WHERE event='candidate-selected'`,["0".repeat(64)]).changes).toBe(itemIds.length);
  } else {
    db.run(`UPDATE lifecycle_events SET reference=json_set(reference,'$.releaseId','release:remaster','$.transferId','transfer:remaster')
      WHERE event='candidate-selected' AND (item_id=? OR ?)`,[itemIds[1]!,Number(scenario === "unanimous-wrong")]);
  }
  const app = f.restart();
  await expect(app.step(job)).rejects.toThrow("Mismatched selection checkpoint");
  expect(f.observations).toEqual(["original"]);
  expect(f.registrations).toEqual(["original"]);
  expect(app.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);
});

test("settlement never infers the selected release from membership without a decision", async () => {
  using f = fixture("fresh");
  const {command,db,step,operation} = f.app;
  const first = await command("first");
  const job = first.jobId!;
  f.state.interrupt = true;
  await expect(step(job)).rejects.toThrow("Lost register response");
  db.run("DELETE FROM lifecycle_events WHERE event='candidate-selected'");
  await command("first","withdraw",{requestId:first.requestId});
  await expect(step(job)).rejects.toThrow("Mismatched selection checkpoint");
  expect(f.observations).toEqual(["original"]);
  expect(operation(job).stage).toBe("settle-add");
  expect(f.registrations).toEqual(["original"]);
});

test("settlement requires the cancelled selection and fresh ownership, identity and mode", async () => {
  using f = fixture();
  const first = await f.app.command("first");
  const job = first.jobId!;
  f.state.interrupt = true;
  await expect(f.app.step(job)).rejects.toThrow("Lost register response");
  await f.app.command("first","withdraw",{requestId:first.requestId});
  const {db,operation,step} = f.restart();
  const {id,state_json} = operation(job);
  db.run("UPDATE operations SET state_json=? WHERE id=?",[JSON.stringify({v:1,choice:offer("remaster")}),id]);
  await expect(step(job)).rejects.toThrow("Mismatched selection checkpoint");
  expect(f.observations).toEqual(["original"]);
  db.run("UPDATE operations SET state_json=? WHERE id=?",[state_json,id]);
  const record = f.records.get(offer("original").transfer.id)!;
  record.labels = ["foreign"];
  await expect(step(job)).rejects.toThrow("Unverified transfer ownership");
  record.labels = ["Podible Items"];
  record.ref = offer("remaster").transfer;
  await expect(step(job)).rejects.toThrow("Interrupted registration changed identity or layout");
  record.ref = offer("original").transfer;
  record.seedOnly = true;
  await expect(step(job)).rejects.toThrow("Transfer mode changed");
  expect(operation(job)).toMatchObject({id,state_json,stage:"settle-add",failures:4});
  record.seedOnly = false;
  await step(job);
  expect(operation(job).status).toBe("cancelled");
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(0);
});

test.each(["fresh","converted"] as const)("a lost registration reply cannot restart with missing or altered ranking evidence (%s)", async storage => {
  using f = fixture(storage);
  const {jobId} = await f.app.command("first");
  f.state.interrupt = true;
  await expect(f.app.run(jobId!)).rejects.toThrow("Lost register response");
  const {db,operation,run} = f.restart();
  const receipt = JSON.parse(operation(jobId!).state_json!);
  expect(receipt).toEqual({v:3,rankingId:expect.stringMatching(/^[a-f0-9]{64}$/)});
  expect(db.query(`SELECT DISTINCT reference ->> '$.rankingId' FROM lifecycle_events
    WHERE event='candidate-selected'`).values()).toEqual([[receipt.rankingId]]);
  expect(db.run("UPDATE lifecycle_rankings SET plan_json=json_set(plan_json,'$.position',1) WHERE ranking_id=?",[receipt.rankingId]).changes).toBe(1);
  await expect(run(jobId!)).rejects.toThrow("Mismatched selection checkpoint");
  expect(db.run("DELETE FROM lifecycle_rankings WHERE ranking_id=?",[receipt.rankingId]).changes).toBe(1);
  await expect(f.restart().run(jobId!)).rejects.toThrow("Mismatched selection checkpoint");
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(0);
});

test.each(["fresh","converted"] as const)("an upgrade resumes its ranked choices after rejecting a complete but inferior disc (%s)", async storage => {
  using f = fixture(storage);
  const { jobId, requestId } = await f.app.command("first");
  await f.app.run(jobId!);
  const [original] = f.published.keys();
  const keys: string[] = [];
  const { ensureAdded } = f.services.client;
  f.services.client.ensureAdded = async input => {
    keys.push(infoHashFromTorrentBytes(input.metainfo));
    return ensureAdded(input);
  };
  f.services.discover = async () => ["equal","inferior","alias","remaster","extra"].map(name => {
    const entry = offer(name);
    if (name === "alias") entry.transfer = offer("inferior").transfer;
    return entry;
  });
  let interrupt = true;
  const fetch = f.services.metainfo;
  f.services.metainfo = async selection => {
    if (selection.release.externalId === "remaster" && interrupt) throw new Error("Interrupted before second add");
    return fetch(selection);
  };
  const upgrade = (await f.app.command("first","upgrade",{requestId})).jobId!;
  f.state.interrupt = true;
  await expect(f.app.run(upgrade)).rejects.toThrow("Lost register response");
  const rank = JSON.parse(f.app.operation(upgrade).state_json!).rankingId;
  expect(f.app.db.query(`SELECT json_array_length(plan_json,'$.attempts') FROM lifecycle_rankings
    WHERE ranking_id=?`).values(rank)).toEqual([[3]]);
  f.services.discover = async () => { throw new Error("Unexpected rediscovery"); };
  const again = f.restart();
  await expect(again.run(upgrade)).rejects.toThrow("Interrupted before second add");
  expect(again.operation(upgrade).stage).toBe("discover");
  again.expectTracks(1,original!);
  expect(f.registrations).toEqual(["original","inferior"]);
  expect([...f.published.keys()]).toEqual([original!]);
  expect(again.db.query(`SELECT reference ->> '$.releaseId', reference ->> '$.reason', reference ->> '$.position'
    FROM lifecycle_events WHERE item_id=? AND event='candidate-rejected' ORDER BY sequence`).values(itemIds[0]!))
    .toEqual([["release:equal","not-improved",0],["release:inferior","not-improved",1]]);
  interrupt = false;
  const resumed = f.restart();
  const decisionOwner = JSON.parse(resumed.operation(upgrade).input_json).acquisitionId;
  const rejected = new AttemptStore(resumed.db).decisions(decisionOwner,itemIds[0]!)
    .filter(entry => entry.event === "candidate-rejected").map(entry => JSON.parse(entry.reference));
  expect(rejected.map(entry => entry.releaseId)).toEqual(["release:equal","release:inferior"]);
  expect(rejected.at(-1)).toMatchObject({releaseId:"release:inferior",position:1,part:0,transferId:"transfer:inferior"});
  await resumed.run(upgrade);
  expect(new Set(keys).size).toBe(2);
  expect(f.registrations).toEqual(["original","inferior","remaster"]);
  expect(f.published.size).toBe(2);
  const remaster = [...f.published.keys()][1]!;
  resumed.expectTracks(1,remaster);
  expect(resumed.db.query("SELECT transfer_id,release_id FROM lifecycle_version_origins WHERE version_id=?").values(remaster))
    .toEqual([["transfer:remaster","release:remaster"]]);
  expect(resumed.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("an unverified upgrade finishes without publishing, leaving room for a future attempt", async () => {
  await using f = await libraryFixture();
  const app = await scenario(f, "unverified-upgrade", true);
  const { original, upgrade } = await albumUpgrade(f.root, app);
  await app.present([original]);
  const request = await app.rpc("items.request", albumRequest);
  await app.run();
  const active = () => app.sql("SELECT item_id, version_id, publisher_id FROM lifecycle_publications WHERE status='active'");
  const before = active();
  expect(before).toHaveLength(1);
  expect(before[0]![2]).toEqual(request.acquisitionId);
  const attempt = async (path: string) => {
    await app.present([{ ...original, visible: false }, { ...upgrade, path }]);
    const { acquisitionId } = await app.rpc("items.upgrade", { requestId: request.requestId });
    await app.run();
    return acquisitionId;
  };
  // The listing promises the right recording. Its files do not identify any tracks.
  const failed = await attempt("Unknown recording.m4b");
  expect(active()).toEqual(before);
  expect(app.sql("SELECT status FROM lifecycle_acquisitions WHERE reason='upgrade'")).toEqual([["finished"]]);
  expect(app.sql("SELECT COUNT(*) FROM lifecycle_publications")).toEqual([[1]]);
  expect(app.count("accepted")).toBe(1);
  const next = await attempt(upgrade.path);
  expect(next).not.toBe(failed);
  expect(active()).toHaveLength(1);
  expect(active()[0]![2]).toBe(next);
  expect(active()[0]![1]).not.toBe(before[0]![1]);
  expect(app.count("accepted")).toBe(2);
  expect(app.sql("SELECT native_id FROM lifecycle_transfers ORDER BY native_id").flat())
    .toEqual([original, upgrade].map(row => sourceRow(f.root, row).infoHash!).sort());
}, 30_000);

test("returning demand after an interrupted retraction restores publication without another transfer", async () => {
  using f = fixture("fresh");
  const first = await f.app.command("first");
  f.state.missingEncore = true;
  await expect(f.app.run(first.jobId!)).rejects.toThrow("Publication not verified");
  await f.app.command("first","withdraw",{requestId:first.requestId});
  const retract = f.services.retract;
  f.services.retract = async (version,ids) => {
    await retract(version,ids);
    throw new Error("Lost retraction response");
  };
  await expect(f.app.run(first.jobId!)).rejects.toThrow("Lost retraction response");
  expect(f.published.size).toBe(0);
  const app = f.restart();
  expect((await app.command("second")).jobId).toBe(first.jobId);
  f.state.missingEncore = false;
  await app.run(first.jobId!);
  expect(f.registrations).toEqual(["original"]);
  app.expectTracks(1,[...f.published.keys()][0]!);
});

for (const partial of [false,true])
test("changed files block activation but not withdrawal of abandoned publications: partial="+partial,async () => {
  using f = fixture();
  const first = await f.app.command("first");
  if (partial) {
    f.services.families[0]!.resolve = async () => ({ workId,items:[tracks[0]!] });
    await f.app.command("second");
  }
  f.state.missingEncore = true;
  await expect(f.app.run(first.jobId!)).rejects.toThrow("Publication not verified");
  const disc = f.disc("original");
  expect(f.app.db.run("UPDATE lifecycle_files SET path=? WHERE id=?",[disc.path+".changed",disc.id]).changes).toBe(1);
  await f.app.command("first","withdraw",{requestId:first.requestId});
  const app = f.restart();
  f.state.missingEncore = false;
  if (partial) {
    await expect(app.run(first.jobId!)).rejects.toThrow("Publication changed");
    expect([...f.published.values()][0]?.map(row => row.itemId)).toEqual([tracks[0]!.id]);
    app.db.run("UPDATE lifecycle_files SET path=? WHERE id=?",[disc.path,disc.id]);
    await app.run(first.jobId!);
  } else {
    await app.run(first.jobId!);
    app.expectTracks(0,null);
    expect(f.published.size).toBe(0);
  }
  expect(f.registrations).toEqual(["original"]);
  expect(f.removals).toEqual([]);
});

test("demand returning during publication adds only the newly wanted track", async () => {
  using f = fixture();
  const { command,step } = f.app;
  const first = await command("first");
  const family = f.services.families[0]!;
  const resolve = family.resolve;
  family.resolve = async () => ({workId,items:[tracks[0]!]});
  await command("second");
  await command("first","withdraw",{requestId:first.requestId});
  family.resolve = resolve;
  const publish = f.services.publish;
  const sent: string[][] = [];
  f.services.publish = async (version,coverage) => {
    sent.push(coverage.map(row => row.itemId));
    await publish(version,coverage);
    if (sent.length === 1) expect((await command("first")).jobId).toBe(first.jobId);
  };
  await step(first.jobId!);
  expect(f.app.operation(first.jobId!)).toMatchObject({ status: "ready", failures: 0 });
  expect(sent).toEqual([[tracks[0]!.id]]);
  expect(f.app.db.query("SELECT status FROM lifecycle_publications").values()).toEqual([["staged"], ["staged"]]);
  await f.restart().run(first.jobId!);
  expect(sent).toEqual(tracks.map(track => [track.id]));
  expect(f.registrations).toEqual(["original"]);
});

test("a stale album index cannot promote a retracted track and retry submits only that track", async () => {
  using f = fixture();
  const job = (await f.app.command("first")).jobId!;
  const { publish, verify, submitted, retract } = f.services;
  const calls: string[][] = [];
  f.services.publish = async (version, coverage) => {
    calls.push(coverage.map(row => row.itemId));
    await publish(version, coverage);
  };
  f.services.verify = async () => "pending" as const;
  await f.app.step(job);
  const [staged] = f.published.keys();
  expect(f.app.operation(job)).toMatchObject({ stage: "verify-publication", status: "waiting" });
  expect(await submitted(staged!, itemIds)).toEqual(itemIds);

  const encore = tracks[1]!.id;
  f.services.verify = async (version, coverage) => {
    const indexed = await verify(version, coverage);
    await retract(version, [encore]);
    return indexed;
  };
  // A receipt change may park the operation or surface a retryable failure.
  await f.app.step(job).catch(() => expect(f.app.repo.jobs.getJobStatus(job)).toBe("queued"));
  expect(await submitted(staged!, itemIds)).toEqual([tracks[0]!.id]);
  f.app.expectTracks(1, null, staged!);
  expect(calls).toEqual([itemIds]);

  f.services.verify = verify;
  const app = f.restart();
  await app.run(job);
  expect(calls).toEqual([itemIds, [encore]]);
  expect(await submitted(staged!, itemIds)).toEqual(itemIds);
  app.expectTracks(1, staged!);
  expect(f.registrations).toEqual(["original"]);
});

test.each(["still wanted", "opening returns", "encore withdrawn later"])(
  "independent tracks in one album have separate retirement clocks (%s)", async scenario => {
    using f = fixture("fresh");
    const { command, run, operation, db, repo } = f.app;
    const family = f.services.families[0]!;
    family.resolve = async catalogId => ({ workId, items: tracks.filter(track => track.id === workId + ":track:" + catalogId) });
    f.services.discover = async scope => [offer(scope.items[0]!.id === tracks[0]!.id ? "original" : "remaster")];
    const opening = { ...album, catalogId: "opening" };
    const first = await command("first", "request", opening);
    await run(first.jobId!);
    const second = await command("second", "request", { ...album, catalogId: "encore" });
    await run(second.jobId!);
    expect(f.registrations).toEqual(["original", "remaster"]);
    const active = () => tracks.map(track => repo.itemJobs.store.item(track.id).active);
    const versions = active();
    expect(versions).toEqual([...f.published.keys()]);

    f.state.seedSeconds = 30 * day;
    const before = Date.now();
    const { jobId } = await command("first", "withdraw", { requestId: first.requestId });
    expect(jobId).toEqual(expect.any(Number));
    const due = operation(jobId!).due_ms;
    expect(due).toBeGreaterThanOrEqual(before + 30 * day * 1000);
    expect(due).toBeLessThanOrEqual(Date.now() + 30 * day * 1000);
    const returned = scenario === "opening returns";
    if (returned) expect((await command("first", "request", opening)).jobId).toBeNull();
    expireGrace(db, 1);
    if (scenario === "encore withdrawn later") {
      const later = await command("second", "withdraw", { requestId: second.requestId });
      await f.app.step(jobId!);
      expect(operation(jobId!)).toMatchObject({status:"waiting",due_ms:operation(later.jobId!).due_ms});
    } else await run(jobId!);

    expect(f.removals).toEqual(returned ? [] : ["original"]);
    expect(f.records.has("transfer:original")).toBe(returned);
    expect(f.records.has("transfer:remaster")).toBe(true);
    expect(active()).toEqual(versions);
    for (const name of ["original", "remaster"])
      expect(readFileSync(f.disc(name).path)).toEqual(Buffer.alloc(4096, name));
  });

test("discovery resumes after provider cooldown without consuming an attempt", async () => {
  using f = fixture("fresh");
  const {jobId} = await f.app.command("first");
  const discover = f.services.discover;
  f.services.discover = async () => { throw new ProviderFailure("Unavailable", 1000, true); };
  await f.app.step(jobId!);
  expect(f.app.operation(jobId!)).toMatchObject({stage:"wait-provider",status:"waiting",failures:0});
  expect(f.registrations).toEqual([]);
  f.services.discover = discover;
  const app = f.restart();
  await app.run(jobId!);
  expect(f.registrations).toEqual(["original"]);
  app.expectTracks(1,[...f.published.keys()][0]!);
});

async function withdrawOriginal(f: ReturnType<typeof fixture>) {
  f.state.seedSeconds = 30 * day;
  const { requestId, jobId } = await f.app.command("first");
  await f.app.run(jobId!);
  const [original] = f.published.keys();
  const retirement = await f.app.command("first", "withdraw", { requestId });
  f.app.expectTracks(0, original!);
  return { original: original!, retireId: retirement.jobId! };
}

test("a producer defers retirement across restart without consuming the withdrawal",async () => {
  using f = fixture();
  const {retireId} = await withdrawOriginal(f);
  expireGrace(f.app.db,1);
  const {clientId,nativeId} = offer("original").transfer;
  const ref = {clientId,infoHash:nativeId};
  const token = f.app.db.transaction(() => new RegistrationJournal(f.app.db).admit(ref,crypto.randomUUID()))();
  await f.app.step(retireId);
  expect(f.app.operation(retireId).status).toBe("waiting");
  expect(f.removals).toEqual([]);
  const app = f.restart();
  app.db.transaction(() => new RegistrationJournal(app.db).release(ref,token))();
  await app.run(retireId);
  expect(f.removals).toEqual(["original"]);
});

test.each(["checking","downloading"] as const)("a client still %s the original files cannot authorize retirement", async state => {
  using f = fixture("fresh");
  const {retireId} = await withdrawOriginal(f);
  expireGrace(f.app.db,1);
  const record = f.records.get("transfer:original")!;
  record.state = state;
  await f.app.step(retireId);
  expect(f.removals).toEqual([]);
  expect(f.app.operation(retireId).status).toBe("waiting");
  record.state = "seeding";
  await f.app.run(retireId);
  expect(f.removals).toEqual(["original"]);
});

test("a complete seed with a local integrity error cannot authorize retirement", async () => {
  using f = fixture();
  const {retireId} = await withdrawOriginal(f);
  expireGrace(f.app.db,1);
  const record = f.records.get("transfer:original")!;
  expect(record.complete).toBe(true);
  record.integrityError = "piece-mismatch";
  await f.app.step(retireId);
  expect(f.app.operation(retireId).status).toBe("waiting");
  expect(f.rpc.sends).toEqual([]);
  delete record.integrityError;
  await f.app.run(retireId);
  expect(f.removals).toEqual(["original"]);
});

test("retirement refuses a changed registration mode even with identical files", async () => {
  using f = fixture();
  const { retireId } = await withdrawOriginal(f);
  expireGrace(f.app.db, 1);
  const record = f.records.get(offer("original").transfer.id)!;
  expect(record.seedOnly).toBe(true);
  record.seedOnly = false;
  await expect(f.app.run(retireId)).rejects.toThrow("Transfer mode changed");
  expect(f.removals).toEqual([]);
  record.seedOnly = true;
  await f.app.run(retireId);
  expect(f.removals).toEqual(["original"]);
});

test.each(["fresh","converted"] as const)("removal retry pins the instance, trackers and latest seed counter across restart (%s)",async storage => {
  using f = fixture(storage);
  const { retireId } = await withdrawOriginal(f);
  expireGrace(f.app.db,1);
  const record = f.records.get(offer("original").transfer.id)!;
  const {announce,id,lastAnnounceTime} = record;
  record.announce = null;
  await f.app.step(retireId);
  expect(f.app.db.query("SELECT 1 FROM lifecycle_events WHERE event='retiring'").all()).toEqual([]);
  record.announce = announce;
  f.rpc.fault = "before-remove";
  await expect(f.app.step(retireId)).rejects.toThrow("No acknowledgement");
  f.state.seedSeconds += 500;
  await expect(f.app.step(retireId)).rejects.toThrow("No acknowledgement");
  expect(f.rpc.sends).toEqual([id,id]);
  f.rpc.fault = undefined;
  const app = f.restart();
  const held = async () => {
    await app.step(retireId);
    expect(app.operation(retireId).status).toBe("waiting");
    expect(f.removals).toEqual([]);
    expect(f.rpc.sends).toEqual([id,id]);
    expect((await app.rpc("second","request",album)).error?.message).toContain("Item retirement in progress");
  };
  // A hold pauses retry without expiring the claim or consuming retries.
  const {clientId,nativeId} = record.ref;
  app.db.run("INSERT INTO lifecycle_versions(id,created_at) VALUES('unresolved','now')");
  app.db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES('unresolved',?,?)",[clientId,nativeId]);
  await held();
  app.db.run("DELETE FROM lifecycle_origin_holds WHERE version_id='unresolved'");
  // Same content, mode and files are not proof of the same registration.
  f.state.session = "session-2";
  await held();
  f.state.session = "session-1";
  record.id++;
  await held();
  record.id = id;
  record.announce = "https://other.invalid/announce";
  await held();
  record.announce = announce;
  record.lastAnnounceTime--;
  await held();
  record.lastAnnounceTime = lastAnnounceTime;
  f.state.seedSeconds--;
  await held();
  f.state.seedSeconds++;
  await app.run(retireId);
  expect(f.rpc.sends).toEqual([id,id,id]);
  expect(f.removals).toEqual(["original"]);
  expect((await app.command("second")).jobId).toBeNull();
});

test.each(["instance","member","mode","session"])("a replacement between observation and conditional removal is not removed: %s",async change => {
  using f = fixture();
  const {retireId} = await withdrawOriginal(f);
  expireGrace(f.app.db,1);
  const {nativeId} = offer("original").transfer;
  const record = f.records.get("transfer:original")!;
  f.rpc.beforeRead = hash => {
    if (f.rpc.reads.length !== 2) return;
    if (change === "instance") record.id++;
    if (change === "session") f.state.session = "replaced";
    if (change === "member") f.downloads.set(hash,f.disc("original").path);
    if (change === "mode") record.seedOnly = false;
  };
  await f.app.step(retireId);
  expect(f.rpc.reads).toEqual([nativeId,nativeId]);
  expect(f.rpc.sends).toEqual([]);
  expect(f.app.db.query("SELECT 1 FROM lifecycle_events WHERE event='retiring'").all()).toEqual([]);
  const app = f.restart();
  expect((await app.command("second")).jobId).toBeNull();
  await app.run(retireId);
  expect(f.removals).toEqual([]);
});

test("a session challenge at dispatch never replays a numeric removal in the new session", async () => {
  using f = fixture();
  const {retireId} = await withdrawOriginal(f);
  expireGrace(f.app.db,1);
  const {id} = f.records.get("transfer:original")!;
  f.rpc.fault = "rotate-session";
  await expect(f.app.step(retireId)).rejects.toThrow("Record-only removal acknowledgement is unavailable");
  expect(f.rpc.sends).toEqual([id]);
  f.rpc.fault = undefined;
  const app = f.restart();
  await app.step(retireId);
  expect(app.operation(retireId).status).toBe("waiting");
  expect(f.rpc.sends).toEqual([id]);
  expect(f.removals).toEqual([]);
  expect(f.records.get("transfer:original")?.id).toBe(id);
});

test("lost removal response blocks demand until the same job reconciles the missing record after restart", async () => {
  using f = fixture();
  const { original, retireId } = await withdrawOriginal(f);
  expireGrace(f.app.db, 1);
  const runId = f.app.operation(retireId).id;
  f.rpc.fault = "after-remove";
  await expect(f.app.run(retireId)).rejects.toThrow("Lost removal response");
  expect(f.records.size).toBe(0);
  expect(f.removals).toEqual(["original"]);

  const app = f.restart();
  expect(app.operation(retireId)).toMatchObject({ id: runId, failures: 1 });
  const events = () => app.db.query(`SELECT item_id,event,reference ->> '$.transferId'
    FROM lifecycle_events WHERE event IN ('retiring','retired') ORDER BY item_id,sequence`).values();
  const transferId = offer("original").transfer.id;
  expect(events()).toEqual(itemIds.map(id => [id, "retiring", transferId]));
  expect((await app.rpc("second", "request", album)).error?.message).toContain("Item retirement in progress");
  app.expectTracks(0, original);

  // The replacement has the same client ID and an empty inventory, but
  // cannot confirm what happened to the original daemon's record.
  const daemon = app.services.retirement;
  const {read} = daemon;
  daemon.read = async (...args) => ({...await read(...args),identityDigest:"f".repeat(64)});
  await expect(app.step(retireId)).rejects.toThrow("Private daemon identity/session/record changed");
  expect(events()).toEqual(itemIds.map(id => [id, "retiring", transferId]));
  expect(f.rpc.sends).toHaveLength(1);
  expect((await app.rpc("second", "request", album)).error?.message).toContain("Item retirement in progress");
  daemon.read = read;

  // A new hold blocks a fresh send, not reconciliation of confirmed absence.
  const {clientId,nativeId} = offer("original").transfer;
  app.db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id) VALUES(?,?,?)",
    [original,clientId,nativeId]);
  f.observations.length = 0;
  await app.run(retireId);
  expect(f.observations).toEqual(["original"]);
  expect(f.rpc.sends).toHaveLength(1);
  expect(f.removals).toEqual(["original"]);
  expect(events()).toEqual(itemIds.flatMap(id => [[id, "retiring", transferId], [id, "retired", transferId]]));
  expect((await app.command("second")).jobId).toBeNull();
  app.expectTracks(1, original);
  expect(f.registrations).toEqual(["original"]);
  expect(readFileSync(f.disc("original").path)).toEqual(Buffer.alloc(4096, "original"));
});

test("repeating an explicit request restores item intent once without replacing the claim or job", async () => {
  using f = fixture("fresh");
  const { command, repo } = f.app;
  const first = await command("first");
  const key = { namespace: "item", id: itemIds[0]! };
  repo.retention.evict(key, { expectedRevision: 0, reason: "Storage pressure" });
  expect(repo.itemJobs.store.item(key.id)).toMatchObject({ evicted: true, claims: 1 });
  expect(await command("first")).toEqual(first);
  expect(await command("first")).toEqual(first);
  expect(repo.itemJobs.store.item(key.id)).toMatchObject({ evicted: false, claims: 1 });
  expect(repo.retention.events(key).map(event => event.action)).toEqual(["evicted","requested"]);
});
