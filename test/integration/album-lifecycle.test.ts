import { operationDispatcher as runWorker } from "../../src/worker/operation-dispatcher";
import { historicalItemFeed } from "../fixtures/historical-reuse";
import { forItemMatches } from "../fixtures/inputs";
import { ProviderFailure } from "@podible/application/providers";
import { tickJob } from "../fixtures/native-worker";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { configureDelivery, drainDeliveries, addressFor } from "../fixtures/notifications";
import type { Database } from "bun:sqlite";
import { application } from "../fixtures/application";
import { expect, spyOn, test } from "bun:test";
import * as downloads from "../../src/media/download-observation";
import { mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { TransmissionAdapter, TransmissionRpc } from "../../src/media/transmission-client";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import type { Coverage } from "@podible/engine/item";
import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { finalizedCanonicalObject } from "../../src/media/canonical-download";
import { testStores, type TestStores } from "../fixtures/stores";
import { mutexDiagnostics } from "../../src/runtime/keyed-mutex";
import { LostLease } from "../../src/runtime/lease";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

import { album, albumClients, workId, tracks, itemIds, day, offer, recentPage } from "../fixtures/album";

type Result = { requestId: string; jobId: number | null };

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
    return result!;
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

async function interruptAfterStage(app: ReturnType<typeof host>, job:number) {
  const {submitted} = app.services;
  app.services.submitted = async () => { throw new Error("Publisher unavailable before submission"); };
  try {
    await expect(app.step(job)).rejects.toThrow("Publisher unavailable before submission");
    expect(app.operation(job).stage).toBe("verify");
  } finally {
    app.services.submitted = submitted;
  }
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
    ...clients, app, policy:registration.policy,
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

test("a redirected download root prevents client registration", async () => {
  using f = fixture("fresh");
  const {downloadRoot,contentRoot} = f.services.storage;
  symlinkSync(contentRoot,downloadRoot,"dir");
  const {jobId} = await f.app.command("first");
  await expect(f.app.step(jobId!)).rejects.toThrow("Download root traverses a symlink");
  expect(f.registrations).toEqual([]);
});

test("an interrupted adoption retries the finalized object without another registration", async () => {
  using f = fixture("fresh");
  const {jobId} = await f.app.command("first");
  const {client,storage} = f.services;
  const files = client.files;
  client.files = async ref => {
    const members = await files(ref);
    if (await finalizedCanonicalObject(storage.contentRoot,f.disc("original").path))
      throw new Error("Lost final inspection read");
    return members;
  };
  await expect(f.app.run(jobId!)).rejects.toThrow("Lost final inspection read");
  expect(f.app.db.query("SELECT id FROM lifecycle_files").all()).toEqual([]);
  expect(f.published.size).toBe(0);
  const path = f.disc("original").path;
  const proof = await finalizedCanonicalObject(storage.contentRoot,path);
  expect(proof).not.toBeNull();
  client.files = files;
  const app = f.restart();
  await app.run(jobId!);
  expect(await finalizedCanonicalObject(storage.contentRoot,path)).toEqual(proof);
  expect(f.registrations).toEqual(["original"]);
  expect([...f.published.values()]).toEqual([itemIds.map(itemId => ({itemId,files:[f.disc("original")]}))]);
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

test.each(["fresh", "converted"] as const)("listeners share a disc through restart, verified upgrade, seed-only reuse and record-only retirement (%s)", async storage => {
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

  f.state.interrupt = true;
  await expect(f.app.run(first.jobId!)).rejects.toThrow("Lost register response");
  expect(f.app.operation(first.jobId!)).toMatchObject({ stage: "register", failures: 1 });
  expect(f.records.size).toBe(1);
  expect(f.app.db.query("SELECT transfer_id FROM lifecycle_acquisition_transfers").values()).toEqual([]);
  f.app.expectTracks(2, null);

  const app = f.restart();
  const { db, run, expectTracks } = app;
  const listeners = db.query<{id:number},[]>("SELECT id FROM users WHERE username IN ('first','second')").all();
  expect(listeners).toHaveLength(2);
  configureDelivery(app.repo,listeners);
  await run(first.jobId!);
  expect(f.registrations).toEqual(["original"]);
  expect(db.query("SELECT transfer_id FROM lifecycle_acquisition_transfers").values()).toEqual([[...f.records.keys()]]);
  const [original] = f.published.keys();
  expect(f.published.get(original!)).toEqual(itemIds.map(itemId => ({ itemId, files: [f.disc("original")] })));
  expectTracks(2, original!);
  const deliveries = await drainDeliveries(app.repo,1+listeners.length*itemIds.length);
  for (const viewer of listeners) expect(deliveries.emails.filter(m => m.to[0] === addressFor(viewer))).toHaveLength(itemIds.length);

  const upgrade = await app.command("first", "upgrade", owner);
  f.state.missingEncore = true;
  await expect(run(upgrade.jobId!)).rejects.toThrow("Publication not verified");
  expect(app.operation(upgrade.jobId!)).toMatchObject({ stage: "verify-publication", failures: 1 });
  await expect(run(upgrade.jobId!)).rejects.toThrow("Publication not verified");
  expect(app.operation(upgrade.jobId!)).toMatchObject({ stage: "verify-publication", failures: 2 });
  const [, remaster] = f.published.keys();
  expect(f.published.get(remaster!)).toEqual(itemIds.map(itemId => ({ itemId, files: [f.disc("remaster")] })));
  expectTracks(2, original!, remaster!);
  f.state.missingEncore = false;
  await run(upgrade.jobId!);
  expectTracks(2, remaster!);
  await drainDeliveries(app.repo,0);
  expect(db.query("SELECT version_id,transfer_id,release_id,part FROM lifecycle_version_origins ORDER BY release_id").values())
    .toEqual([[original!, "transfer:original", "release:original", 0], [remaster!, "transfer:remaster", "release:remaster", 0]]);

  const mirrors = ["mirror-a", "mirror-b"];
  for (const mirror of mirrors) {
    f.state.mirror = mirror;
    const reuse = await app.command("first", "reuse", owner);
    if (mirror === "mirror-a") {
      const removed = db.query<{acquisition_id:string;transfer_id:string;release_id:string;part:number},[string]>(
        "DELETE FROM lifecycle_version_origins WHERE version_id=? RETURNING acquisition_id,transfer_id,release_id,part").all(remaster!);
      expect(removed).toHaveLength(1);
      await expect(run(reuse.jobId!)).rejects.toThrow("Missing active files or origins");
      expect(f.registrations).toEqual(["original","remaster"]);
      const origin = removed[0]!;
      expect(db.run("INSERT INTO lifecycle_version_origins VALUES(?,?,?,?,?)",
        [remaster!,origin.acquisition_id,origin.transfer_id,origin.release_id,origin.part]).changes).toBe(1);
      const readMembers = f.services.client.files;
      f.services.client.files = async ref => {
        expect(ref.nativeId).toBe(offer("mirror-a").transfer.nativeId);
        return [{index:0,path:f.disc("original").path}];
      };
      await expect(run(reuse.jobId!)).rejects.toThrow("Reuse requires the exact active files");
      expect(db.query("SELECT transfer_id,file_id,seeded_at IS NOT NULL FROM lifecycle_seed_files").values())
        .toEqual([[offer("mirror-a").transfer.id,f.disc("remaster").id,0]]);
      f.services.client.files = readMembers;
    }
    await run(reuse.jobId!);
  }
  const transfers = ["original", "remaster", ...mirrors];
  expect(f.registrations).toEqual(transfers);
  expect(f.published.size).toBe(2);
  expect(db.query("SELECT transfer_id,file_id FROM lifecycle_seed_files ORDER BY transfer_id").values())
    .toEqual(mirrors.map(name => [offer(name).transfer.id, f.disc("remaster").id]));
  for (const id of itemIds) {
    expect(db.query(`SELECT event,reference FROM lifecycle_events
      WHERE item_id=? AND event IN ('activated','reused') ORDER BY sequence`).values(id))
      .toEqual([["activated", original], ["activated", remaster], ...mirrors.map(name => ["reused", offer(name).transfer.id])]);
  }

  expect((await app.command("first", "withdraw", owner)).jobId).toBeNull();
  expectTracks(1, remaster!);
  const before = Date.now();
  const retirement = await app.command("second", "withdraw", { requestId: second.requestId });
  const retireId = retirement.jobId!;
  const scheduled = app.operation(retireId).due_ms;
  expect(scheduled).toBeGreaterThanOrEqual(before + 30 * day * 1000);
  expect(scheduled).toBeLessThanOrEqual(Date.now() + 30 * day * 1000);
  expectTracks(0, remaster!);

  // An early wake cannot bypass grace, and elapsed grace cannot waive the seed floor.
  f.observations.length = 0;
  await app.step(retireId);
  expect(f.observations).toEqual([]);
  expect(app.operation(retireId).status).toBe("waiting");
  expect(f.removals).toEqual([]);
  expireGrace(db, 2);
  await app.step(retireId);
  expect(app.operation(retireId).status).toBe("waiting");
  expect(f.removals).toEqual([]);
  expect(f.observations.sort()).toEqual([...transfers].sort());
  f.state.seedSeconds = 30 * day;
  await run(retireId);
  expect(f.removals.sort()).toEqual(transfers.sort());
  expect(f.records.size).toBe(0);
  expectTracks(0, remaster!);
  expect(db.query("SELECT id FROM lifecycle_files ORDER BY id").values()).toEqual([f.disc("original").id,f.disc("remaster").id].sort().map(id=>[id]));
  for (const name of ["original", "remaster"]) {
    expect(readFileSync(f.disc(name).path)).toEqual(Buffer.alloc(4096, name));
  }
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
}, 15_000);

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

test("album admission resumes a failed registration without another search or add", async () => {
  using f = fixture("fresh");
  const job = (await f.app.command("first")).jobId!;
  f.app.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [job]);
  f.state.interrupt = true;
  await expect(f.app.step(job)).rejects.toThrow("Lost register response");
  const { id, state_json } = f.app.operation(job);
  expect(f.app.operation(job)).toMatchObject({ stage: "register", status: "failed" });

  const app = f.restart();
  f.services.discover = async () => { throw new Error("Unexpected rediscovery"); };
  expect((await app.command("second")).jobId).toBe(job);
  expect(app.operation(job)).toMatchObject({ id, state_json, stage: "register", status: "ready" });
  await app.run(job);
  app.expectTracks(2, [...f.published.keys()][0]!);
  expect(f.registrations).toEqual(["original"]);
});

test.each(["album", "opening", "archived"])("album admission replaces effect-free failed discovery for %s", async scope => {
  using f = fixture();
  const first = await f.app.command("first");
  const job = first.jobId!;
  f.app.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [job]);
  const discover = f.services.discover;
  f.services.discover = async () => { throw new Error("Search unavailable"); };
  await expect(f.app.step(job)).rejects.toThrow("Search unavailable");
  expect(f.app.operation(job)).toMatchObject({ stage: "discover", status: "failed" });
  if (scope === "archived") {
    const run = f.app.operation(job).id;
    f.app.db.run(`CREATE TABLE terminal_history AS
      SELECT j.id AS job_id,e.run_id,j.execution_generation AS generation,j.type,'failed' AS status,
        j.created_at AS updated_at,NULL AS error,1 AS attempt_count,NULL AS failure_json
      FROM jobs j JOIN job_executions e ON e.job_id=j.id WHERE j.id=?`, [job]);
    f.app.db.run("DELETE FROM operations WHERE id=?", [run]);
  }

  const app = f.restart();
  f.services.discover = discover;
  const family = f.services.families[0]!, resolve = family.resolve;
  if (scope === "opening") family.resolve = async () => ({ workId, items: [tracks[0]!] });
  const replacement = (await app.command("second")).jobId!;
  expect(replacement).not.toBe(job);
  expect(app.repo.jobs.getJobStatus(job)).toBe("failed");
  const reservations = () => app.db.query(`SELECT m.item_id,j.id FROM lifecycle_acquisition_items m
    JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id JOIN jobs j USING(acquisition_id)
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
  expect(app.db.query("SELECT status FROM lifecycle_acquisitions WHERE id=(SELECT acquisition_id FROM jobs WHERE id=?)")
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

test("a moved download cannot reconcile a lost registration reply", async () => {
  using f = fixture();
  const { jobId } = await f.app.command("first");
  f.state.interrupt = true;
  await expect(f.app.step(jobId!)).rejects.toThrow("Lost register response");
  expect(f.registrations).toEqual(["original"]);
  f.records.get(offer("original").transfer.id)!.location.relativePath = "moved-download";
  await expect(f.restart().step(jobId!)).rejects.toThrow("Interrupted registration changed identity or layout");
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(0);
});

test.each(["manifest","directory"] as const)("a changed seed %s cannot credit a different transfer", async change => {
  using f = fixture("fresh");
  const {command,run,db} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const owner = {requestId:first.requestId};
  await run((await command("first","upgrade",owner)).jobId!);
  const job = (await command("first","reuse",owner)).jobId!;
  const {metainfo,client:{ensureAdded}} = f.services;
  if (change === "manifest") {
    f.services.metainfo = () => metainfo(offer("mirror-b"));
  } else {
    f.services.client.ensureAdded = async (...args) => {
      const transfer = await ensureAdded(...args);
      f.records.get(offer("mirror-a").transfer.id)!.location.relativePath = "wrong-seed-directory";
      return transfer;
    };
  }
  await expect(run(job)).rejects.toThrow(change === "manifest" ? "advertised identity" : "exact active files");
  expect(f.registrations.includes("mirror-a")).toBe(change === "directory");
  expect(db.query("SELECT transfer_id,file_id,seeded_at IS NOT NULL FROM lifecycle_seed_files").values())
    .toEqual(change === "directory" ? [[offer("mirror-a").transfer.id,f.disc("remaster").id,0]] : []);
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

test("a lost seed add resumes with the original layout even when the indexer goes offline", async () => {
  using f = fixture("fresh");
  const first = await f.app.command("first");
  await f.app.run(first.jobId!);
  const job = (await f.app.command("first","reuse",{requestId:first.requestId})).jobId!;
  f.state.interrupt = true;
  await expect(f.app.step(job)).rejects.toThrow("Lost register response");
  const pending = f.app.db.query(`SELECT operation_id, value_json->>'$.planId' FROM lifecycle_reuse_pending`).values();
  expect(pending).toHaveLength(1);
  f.services.metainfo = async () => { throw Error("Provider offline"); };
  const resumed = f.restart();
  await resumed.run(job);
  expect(resumed.db.query("SELECT * FROM lifecycle_reuse_pending").all()).toEqual([]);
  expect(resumed.db.query(`SELECT operation_id, value_json->>'$.planId' FROM lifecycle_reuse_plans`).values()).toEqual(pending);
  expect(resumed.db.query("SELECT outcome_kind FROM lifecycle_reuse_operations WHERE job_id=?").values(job)).toEqual([["seeding"]]);
  expect(f.registrations).toEqual(["original","mirror-a"]);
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

test.each(["payload","inbox"])("registered recent rejects changed %s before selection",async fault=>{
  using f = fixture("fresh");
  const {repo,command,run,db} = f.app;
  f.services.discover = async ()=>[];
  const first = await command("first");
  await run(first.jobId!);
  const match = historicalItemFeed(forItemMatches(repo),f.services,workId,[offer("original")]);
  await run(match!.id);
  const job = repo.jobs.listJobsByType("item_lifecycle").find(job=>job.id!==first.jobId)!;
  if (fault==="payload") db.run("UPDATE jobs SET payload_json=json_remove(payload_json,'$.feed') WHERE id=?",[job.id]);
  else db.run("UPDATE release_inbox SET payload_json='{}'");
  await expect(f.restart().step(job.id)).rejects.toThrow(fault==="payload"?"Mismatched job acquisition":"Missing retained item offer");
  expect(f.registrations).toEqual([]);
});

test.each(["saved","feed"] as const)("registered %s offer seeds the approved files without rediscovery",async origin=>{
  using f = fixture("fresh");
  const discover = f.services.discover;
  let rows:Awaited<ReturnType<typeof discover>> = [];
  f.services.discover = async scope=>{
    rows = await discover(scope);
    const primary = rows.find(row=>row.release.externalId==="original")!;
    const matchingCopies = rows.filter(row=>row.release.externalId.startsWith("mirror-")).reverse();
    return origin==="saved" ? [{...primary,matchingCopies}] : [primary];
  };
  // Lose the post-commit kick, not the approval. The independent clock
  // must still be able to enqueue these copies on a new connection.
  if (origin==="saved") f.app.db.run(`CREATE TEMP TRIGGER interrupt_copy_kick BEFORE UPDATE ON operations
    WHEN NEW.kind='dispatch-selected-copies' AND NEW.lease IS NOT NULL
    BEGIN SELECT RAISE(ABORT,'copy clock unavailable'); END`);
  await f.app.run((await f.app.command("first")).jobId!);
  const app = f.restart();
  f.services.discover = async ()=>{throw Error("Unexpected rediscovery");};
  if (origin==="feed") {
    const mirrors = rows.filter(row=>row.release.externalId.startsWith("mirror-")).reverse();
    expect(()=>historicalItemFeed(forItemMatches(app.repo),f.services,workId,[{...mirrors[0]!,
      release:{...mirrors[0]!.release,externalId:"https://private.invalid/token"}}])).toThrow();
    f.services.recent = async family=>{
      expect(family).toBe(album.family);
      return recentPage(mirrors);
    };
    await app.run(app.repo.jobs.schedule({type:"indexer_feed_sync"}).id);
    const [feed] = app.repo.jobs.listJobsByType("torrent_reuse_feed");
    await app.run(feed!.id);
  } else {
    expect(app.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(0);
    expect(await runWorker({db:app.repo.db,getSettings:()=>app.repo.settings.ensureSettings(),itemServices:f.services})()).toBe(true);
    expect(await runWorker({db:app.repo.db,getSettings:()=>app.repo.settings.ensureSettings(),itemServices:f.services})()).toBe(false);
    expect(app.db.query("SELECT DISTINCT target_id FROM lifecycle_selected_copies").values()).toEqual([[workId]]);
  }
  const [job] = app.repo.jobs.listJobsByType("torrent_reuse");
  const claimed = f.restart();
  f.state.interrupt = true;
  await expect(claimed.step(job!.id)).rejects.toThrow("Lost register response");
  expect(claimed.db.query("SELECT count(*) FROM lifecycle_reuse_pending").values()).toEqual([[1]]);
  if (origin==="feed") claimed.db.run("DELETE FROM release_inbox");
  else claimed.db.run("DELETE FROM lifecycle_selected_copies");
  f.services.metainfo = async ()=>{throw Error("Provider offline");};
  const resumed = f.restart();
  await resumed.run(job!.id);
  const receipt = resumed.repo.crossSeed.seedReceipt(JSON.parse(job!.payload_json!).operationId)!;
  expect(receipt.jobId).toBe(job!.id);
  expect(receipt.command).toMatchObject({offer:{transfer:{id:"transfer:mirror-a",nativeId:f.records.get("transfer:mirror-a")!.ref.nativeId}}});
  expect(receipt.origin).toBe(origin==="feed"?"rss":"acquisition-search");
  expect("source" in receipt.command ? receipt.command.source : undefined).toBeDefined();
  expect(receipt.outcome?.kind).toBe("seeding");
  expect(f.registrations).toEqual(["original","mirror-a"]);
  expect(resumed.db.query("SELECT transfer_id,file_id,seeded_at IS NOT NULL FROM lifecycle_seed_files").values())
    .toEqual([["transfer:mirror-a",f.disc("original").id,1]]);
});

test.each(["decision","feed","policy","foreign"] as const)("registered reuse rejects changed %s evidence",async fault=>{
  using f = fixture("fresh");
  const {repo,command,run,db} = f.app;
  const discover = f.services.discover;
  let mirrors:Awaited<ReturnType<typeof discover>> = [];
  f.services.discover = async scope=>{
    const rows = await discover(scope);
    mirrors = rows.filter(row=>row.release.externalId==="mirror-a");
    return rows;
  };
  await run((await command("first")).jobId!);
  if (fault==="foreign") {
    const mirror = mirrors[0]!;
    expect(()=>historicalItemFeed(forItemMatches(repo),f.services,workId,[{...mirror,transfer:{...mirror.transfer,clientId:"foreign"}}]))
      .toThrow("Foreign seed client");
    expect(repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(0);
    return;
  }
  const feed = historicalItemFeed(forItemMatches(repo),f.services,workId,mirrors);
  expect(feed).toBeDefined();
  await run(feed!.id);
  const [job] = repo.jobs.listJobsByType("torrent_reuse");
  f.services.discover = async ()=>{throw Error("Unexpected rediscovery");};
  if (fault==="decision") db.run("UPDATE lifecycle_reuse_operations SET value_json=json_set(value_json,'$.command.grant.version','other')");
  if (fault==="feed") db.run("UPDATE release_inbox SET payload_json='{}'");
  if (fault==="policy") f.state.mirror = "not-an-offer";
  const resumed = f.restart();
  if (fault==="policy") await resumed.run(job!.id);
  else await expect(resumed.run(job!.id)).rejects.toThrow(fault==="decision"?"Seed selection changed":"Missing retained item offer");
  expect(f.registrations).toEqual(["original"]);
  expect(resumed.db.query("SELECT * FROM lifecycle_seed_files").all()).toEqual([]);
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
  expect(db.query("SELECT acquisition_id IS NULL FROM jobs WHERE id=?").values(job)).toEqual([[1]]);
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

test.each(["inactive","replaced"] as const)("a complete but %s seed must not count as active", async scenario => {
  using f = fixture("fresh");
  const {command,run,step,db} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const owner = {requestId:first.requestId};
  await run((await command("first","upgrade",owner)).jobId!);
  const {ensureAdded,resumeSeedOnly} = f.services.client;
  const id = offer("mirror-a").transfer.id;
  f.services.client.ensureAdded = async (...args) => {
    const ref = await ensureAdded(...args);
    f.records.get(id)!.state = "inactive";
    return ref;
  };
  f.services.client.resumeSeedOnly = async (ref,guard) => {
    if (scenario === "replaced") f.records.get(id)!.registrationDigest = "b".repeat(64);
    await resumeSeedOnly!(ref,guard);
  };
  const job = (await command("first","reuse",owner)).jobId!;
  const seeds = () => db.query("SELECT transfer_id,file_id,seeded_at IS NOT NULL FROM lifecycle_seed_files").values();
  if (scenario === "replaced") {
    await expect(step(job)).rejects.toThrow("Seed changed before control");
    expect(f.records.get(id)?.state).toBe("inactive");
    expect(seeds()).toEqual([[id,f.disc('remaster').id,0]]);
    return;
  }
  await step(job);
  expect(seeds()).toEqual([[id,f.disc('remaster').id,0]]);
  expect(f.app.operation(job).status).toBe("waiting");
  const resumed = f.restart();
  f.services.metainfo = async () => { throw Error("Provider offline"); };
  await resumed.run(job);
  expect(resumed.db.query(`SELECT s.transfer_id FROM lifecycle_seed_files s JOIN lifecycle_reuse_operations o
    USING(operation_id) JOIN lifecycle_reuse_plans p USING(operation_id)
    JOIN lifecycle_transfers t ON t.id=s.transfer_id AND t.registration_id=s.registration_no
    WHERE o.outcome_kind='seeding' AND s.seeded_at IS NOT NULL AND o.job_id=?
    AND NOT EXISTS (SELECT 1 FROM lifecycle_reuse_pending WHERE operation_id=s.operation_id)`).values(job)).toEqual([[id]]);
  expect(f.registrations).toEqual(["original","remaster","mirror-a"]);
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

test("a crash after the final confirmed add resumes the group without registering either disc again", async () => {
  using f = fixture("fresh");
  const {job} = await startMultipart(f,"confirmed");
  Object.assign(f.records.get("transfer:part-2")!,{complete:true,state:"seeding"});
  using register = spyOn(f.services.client, "ensureAdded");
  await f.restart().run(job);
  expect(register).not.toHaveBeenCalled();
  expect(f.registrations).toEqual(parts);
  expect(f.published.size).toBe(1);
});

test("an interrupted second seal cannot hand the first disc to inspection", async () => {
  using f = fixture("fresh");
  const {job} = await startMultipart(f,"waiting");
  Object.assign(f.records.get("transfer:part-2")!,{complete:true,state:"seeding"});
  const {client} = f.services;
  const seal = client.sealDownload!, files = client.files;
  const inspected:string[] = [];
  client.files = async ref => {
    inspected.push(ref.nativeId);
    return files(ref);
  };
  client.sealDownload = async ref => {
    if (ref.nativeId === offer("part-2").transfer.nativeId) throw Error("Second seal interrupted");
    await seal(ref);
  };
  await expect(f.restart().step(job)).rejects.toThrow("Second seal interrupted");
  expect(f.records.get("transfer:part-1")!.seedOnly).toBe(true);
  expect(inspected).toEqual([]);
  expect(f.published.size).toBe(0);
  client.sealDownload = seal;
  await f.restart().run(job);
  expect(new Set(inspected)).toEqual(new Set(parts.map(name => offer(name).transfer.nativeId)));
  expect(f.registrations).toEqual(parts);
  expect(f.published.size).toBe(1);
});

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

test("progress on a sibling cannot hide a stalled part; restart and outage preserve the choice", async () => {
  using f = fixture();
  const {job} = await startMultipart(f,"waiting");
  let app = f.restart();
  const slow = f.records.get("transfer:part-2")!;
  const moving = f.records.get("transfer:part-1")!;
  moving.state = "downloading";
  moving.complete = false;
  const start = Date.parse(slow.observedAt);
  async function advance(minutes:number) {
    moving.bytesDone = minutes;
    moving.observedAt = slow.observedAt = new Date(start + minutes * 60_000).toISOString();
    await app.step(job);
  }
  f.state.online = false;
  await advance(11);
  expect(app.operation(job).status).toBe("waiting");
  f.state.online = true;
  await advance(20);
  app = f.restart();
  await advance(29);
  expect(JSON.parse(app.operation(job).state_json!).members).toMatchObject([
    {nativeId:offer("part-1").transfer.nativeId,saved:{progress:{lastBytes:29,progressedAt:start+29*60_000}}},
    {nativeId:offer("part-2").transfer.nativeId,saved:{progress:{lastBytes:0,progressedAt:start+20*60_000}}},
  ]);
  expect(f.registrations).toEqual(parts);
  await advance(30);
  expect(f.registrations).toEqual([...parts,"replacement"]);
  expect(app.db.query(`SELECT DISTINCT reference ->> '$.releaseId',reference ->> '$.reason'
    FROM lifecycle_events WHERE event='candidate-rejected'`).values()).toEqual([["release:part-2","stalled"]]);
  await app.run(job);
  expect(f.published.size).toBe(1);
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

test("multipart album reconciles the second add after restart and retires only its exact file origins", async () => {
  using f = fixture();
  const { job, requestId } = await startMultipart(f, "lost");
  const app = f.restart();
  await app.run(job);
  expect(f.observations[0]).toBe("part-2");
  expect(f.registrations).toEqual(parts);
  expect([...f.published.values()]).toEqual([itemIds.map(itemId => ({
    itemId, files: [f.disc(itemId.endsWith(":opening") ? "part-1" : "part-2")],
  }))]);
  const [version] = f.published.keys();
  app.expectTracks(1, version!);
  expect(app.repo.jobs.acquisitionParts!.match(itemIds[0]!,parts.map(name => offer(name).release.id)))
    .toMatchObject({version,owner:job,slots:parts.map(name => ({writer:job,transfer:offer(name).transfer.id}))});
  expect(app.db.query("SELECT count(*) FROM lifecycle_acquisitions").values()).toEqual([[1]]);
  expect(app.db.query(`SELECT item_id,file_id,transfer_id,release_id FROM lifecycle_file_sources
    JOIN lifecycle_version_origins USING(version_id,acquisition_id,part)
    WHERE version_id=? ORDER BY part`).values(version!))
    .toEqual(parts.map((name, i) => [tracks[i]!.id, f.disc(name).id, offer(name).transfer.id, offer(name).release.id]));
  for (const name of parts) expect(app.repo.itemJobs.registrationFiles(offer(name).transfer.id)).toEqual([f.disc(name)]);
  expect(app.repo.itemJobs.retirement.candidates(workId)).toEqual([]);

  const retire = (await app.command("first", "withdraw", { requestId })).jobId!;
  expireGrace(app.db, 1);
  await app.step(retire);
  expect(app.operation(retire).status).toBe("waiting");
  expect(f.removals).toEqual([]);
  f.state.seedSeconds = 30 * day;
  await app.run(retire);
  expect(f.removals.sort()).toEqual(parts);
  for (const name of parts) expect(readFileSync(f.disc(name).path)).toEqual(Buffer.alloc(4096, name));
});

function unrelatedWriter(repo: TestStores) {
  return repo.itemJobs.request(1,"album",{
    workId:"album:other",items:[{id:"album:other:track",format:"album-track",policyKey:"standard"}],
  }).jobId!;
}

test("multipart album rejects a delegated slot before staging an inline choice", async () => {
  using f = fixture("fresh");
  const { job } = await startMultipart(f, "waiting");
  Object.assign(f.records.get("transfer:part-2")!,{complete:true,state:"seeding"});
  const observe = f.services.client.inspectGroup!;
  let changed = 0;
  f.services.client.inspectGroup = async transfers => {
    const rows = await observe(transfers);
    changed = f.app.db.run("UPDATE lifecycle_choice_parts SET writer_job_id=? WHERE position=1 AND writer_job_id=?",
      [unrelatedWriter(f.app.repo),job]).changes;
    return rows;
  };
  const failure = await f.app.step(job).catch((error: unknown) => error);
  expect(changed).toBe(1);
  expect(f.app.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);
  f.app.expectTracks(1, null);
  expect(f.published.size).toBe(0);
  expect(f.registrations).toEqual(parts);
  expect(failure).toBeInstanceOf(Error);
});

test("a stale publication batch stops before the first external write after restart", async () => {
  using f = fixture("fresh");
  const job = (await f.app.command("first")).jobId!;
  await interruptAfterStage(f.app,job);
  const {versionId} = JSON.parse(f.app.operation(job).state_json!);
  expect(f.app.db.run("UPDATE lifecycle_publication_scopes SET revision=revision+1").changes).toBe(1);
  const app = f.restart();
  await expect(app.step(job)).rejects.toThrow("Scope changed during publication");
  expect(f.published.size).toBe(0);
  app.expectTracks(1,null,versionId);
});

test.each(["choice deleted", "slot deleted", "role replaced during verification"] as const)(
  "multipart album requires ordered provenance after staging: %s", async fault => {
    using f = fixture();
    const { job } = await startMultipart(f, "waiting");
    Object.assign(f.records.get("transfer:part-2")!,{complete:true,state:"seeding"});
    await interruptAfterStage(f.app,job);
    const staged = f.app.operation(job);
    expect(staged.stage).toBe("verify");
    const { versionId } = JSON.parse(staged.state_json!);
    f.app.expectTracks(1, null, versionId);
    const duringVerify = fault === "role replaced during verification";
    if (!duringVerify) {
      const sql = fault === "choice deleted" ? "DELETE FROM lifecycle_choices WHERE version_id=?" :
        "DELETE FROM lifecycle_choice_parts WHERE position=1 AND choice_id IN (SELECT id FROM lifecycle_choices WHERE version_id=?)";
      expect(f.app.db.run(sql, [versionId]).changes).toBe(1);
    }
    const app = f.restart();
    const { publish, verify } = f.services;
    let writes = 0, changed = 0;
    f.services.publish = async (version, coverage) => {
      writes++;
      await publish(version, coverage);
    };
    if (duringVerify) f.services.verify = async (version, coverage) => {
      const proof = await verify(version, coverage);
      expect(proof).toEqual(itemIds);
      changed = app.db.run("UPDATE lifecycle_choice_parts SET writer_job_id=? WHERE position=1 AND writer_job_id=?",
        [unrelatedWriter(app.repo),job]).changes;
      return proof;
    };
    const failure = await app.step(job).catch((error: unknown) => error);
    expect(writes).toBe(duringVerify ? 1 : 0);
    if (duringVerify) expect(changed).toBe(1);
    app.expectTracks(1, null, versionId);
    expect(f.registrations).toEqual(parts);
    expect(failure).toBeInstanceOf(Error);
  });

test.each(["publish", "verify"])("multipart album cannot swap track bindings during %s after a lost add reply", async phase => {
  using f = fixture();
  const { job } = await startMultipart(f, "lost");
  const app = f.restart();
  await interruptAfterStage(app,job);
  const { versionId } = JSON.parse(app.operation(job).state_json!);
  const { publish, verify } = f.services;
  const swap = (coverage: Coverage) => {
    const [first, second] = coverage;
    [first!.files, second!.files] = [second!.files, first!.files];
  };
  if (phase === "publish") {
    f.services.publish = async (version, coverage) => {
      await Promise.resolve();
      swap(coverage);
      await publish(version, coverage);
    };
  } else {
    f.services.verify = async (version, coverage) => {
      const proof = await verify(version, coverage);
      swap(coverage);
      return proof;
    };
  }
  await expect(app.step(job)).rejects.toThrow();
  app.expectTracks(1, null, versionId);
  f.services.publish = publish;
  f.services.verify = verify;
  const retry = f.restart();
  await retry.run(job);
  retry.expectTracks(1, versionId);
  expect(f.published.get(versionId)).toEqual(itemIds.map(itemId => ({
    itemId, files: [f.disc(itemId.endsWith(":opening") ? "part-1" : "part-2")],
  })));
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

test("a writer replaced during observation cannot authorize the next multipart add", async () => {
  using f = fixture();
  const { job } = await startMultipart(f, "lost");
  const app = f.restart();
  let writes = 0;
  f.services.client.inspect = async transfer => {
    expect(transfer.nativeId).toBe(offer("part-2").transfer.nativeId);
    expect(app.db.run("UPDATE lifecycle_choice_parts SET writer_job_id=? WHERE position=0 AND writer_job_id=?",
      [unrelatedWriter(app.repo),job]).changes).toBe(1);
    throw new TorrentNotFoundError();
  };
  f.services.client.ensureAdded = async () => { writes++; throw new Error("Unexpected registration"); };
  await expect(app.step(job)).rejects.toThrow("Incomplete ordered choice ownership");
  expect(writes).toBe(0);
  expect(f.published.size).toBe(0);
});

test("a lost multipart writer cannot use a missing sibling to start a replacement", async () => {
  using f = fixture();
  const { job } = await startMultipart(f, "waiting");
  const app = f.restart();
  const observe = f.services.client.inspectGroup!;
  f.services.client.inspectGroup = async transfers => {
    expect(app.db.run("UPDATE lifecycle_choice_parts SET writer_job_id=? WHERE position=0 AND writer_job_id=?",
      [unrelatedWriter(app.repo),job]).changes).toBe(1);
    expect(f.records.delete("transfer:part-2")).toBe(true);
    return observe(transfers);
  };
  await expect(app.step(job)).rejects.toThrow("Incomplete ordered choice ownership");
  expect(f.registrations).toEqual(parts);
  expect(app.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
  app.expectTracks(1,null);
});

test.each(["lost","invented"])("a %s writer stops multipart recovery before another client call", async change => {
  using f = fixture();
  const { job } = await startMultipart(f, "lost");
  const app = f.restart();
  expect(app.db.query<{writer:number|null},[]>("SELECT writer_job_id AS writer FROM lifecycle_choice_parts ORDER BY position").all())
    .toEqual([{writer:job},{writer:null}]);
  const result = change === "lost"
    ? app.db.run("UPDATE lifecycle_choice_parts SET writer_job_id=NULL WHERE position=0")
    : app.db.run(`UPDATE lifecycle_choice_parts SET writer_job_id=?,release_id=offer,
        transfer_id='transfer:part-2' WHERE position=1`,[job]);
  expect(result.changes).toBe(1);
  await expect(app.step(job)).rejects.toThrow("Incomplete ordered choice ownership");
  expect(f.observations).toEqual([]);
  expect(f.registrations).toEqual(parts);
  expect(f.published.size).toBe(0);
  app.expectTracks(1,null);
});

test("a restarted multipart observation never falls back to separate client reads", async () => {
  using f = fixture("fresh");
  const {job} = await startMultipart(f,"waiting");
  delete f.services.client.inspectGroup;
  await expect(f.restart().step(job)).rejects.toThrow("Client cannot safely register");
  expect(f.observations).toEqual([]);
  expect(f.published.size).toBe(0);
});

test.each(parts)("multipart album requires one snapshot with ownership of %s", async name => {
  using f = fixture();
  const {job} = await startMultipart(f, "waiting");
  Object.assign(f.records.get("transfer:part-2")!,{complete:true,state:"seeding"});
  f.services.client.inspect = async () => { throw new Error("Cannot assemble a group from sequential reads"); };
  const snapshot = f.services.client.inspectGroup!;
  f.services.client.inspectGroup = async transfers => {
    expect(transfers.map(t => t.nativeId)).toEqual(parts.map(name => offer(name).transfer.nativeId));
    const key = offer(name).transfer.id;
    f.records.set(key, {...f.records.get(key)!,labels:["foreign"]});
    return snapshot(transfers);
  };
  const app = f.restart();
  await expect(app.step(job)).rejects.toThrow("Unverified transfer ownership");
  expect(f.records.get(offer(name).transfer.id)).toMatchObject({ labels:["foreign"] });
  expect(f.registrations).toEqual(parts);
  expect(f.published.size).toBe(0);
  app.expectTracks(1, null);
  expect(app.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);
  expect(app.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
});

test.each(["origin", "attachment", "pair", "writer", "selection"])("multipart album protects both discs if the second %s is lost", async missing => {
  using f = fixture();
  const { job, requestId } = await startMultipart(f, "waiting");
  Object.assign(f.records.get("transfer:part-2")!,{complete:true,state:"seeding"});
  const app = f.restart();
  await app.run(job);
  expect(f.registrations).toEqual(parts);
  expect(f.published.size).toBe(1);
  const [version] = f.published.keys();
  app.expectTracks(1, version!);
  const retire = (await app.command("first", "withdraw", { requestId })).jobId!;
  // A pinned version prevents removing the acquisition's transfer until its origin is gone.
  const sql = missing === "origin"
    ? "DELETE FROM lifecycle_version_origins WHERE transfer_id='transfer:part-2' AND version_id=?"
    : missing === "selection"
    ? "DELETE FROM lifecycle_choices WHERE version_id=?"
    : missing === "writer"
    ? `UPDATE lifecycle_choice_parts SET writer_job_id=NULL WHERE position=1
       AND choice_id IN (SELECT id FROM lifecycle_choices WHERE version_id=?)`
    : missing === "pair"
    ? `DELETE FROM lifecycle_source_pairs WHERE transfer_id='transfer:part-2'
       AND acquisition_id=(SELECT acquisition_id FROM lifecycle_versions WHERE id=?)`
    : `DELETE FROM lifecycle_acquisition_transfers WHERE transfer_id='transfer:part-2'
       AND acquisition_id=(SELECT acquisition_id FROM lifecycle_versions WHERE id=?)`;
  const damage = () => app.db.query(sql).run(version!);
  if (missing === "attachment" || missing === "pair") {
    expect(damage).toThrow("FOREIGN KEY");
    app.db.exec("PRAGMA foreign_keys=OFF");
    try {
      expect(damage().changes).toBe(1);
    } finally {
      app.db.exec("PRAGMA foreign_keys=ON");
    }
  } else {
    expect(damage().changes).toBe(1);
  }
  expireGrace(app.db, 1);
  f.state.seedSeconds = 30 * day;
  expect(app.repo.itemJobs.retirement.candidates(workId)).toEqual([]);
  await app.run(retire);
  expect(f.removals).toEqual([]);
  expect(f.records.size).toBe(2);
  for (const name of parts) expect(readFileSync(f.disc(name).path)).toEqual(Buffer.alloc(4096, name));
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

test("a ranking cannot supply a transfer outside discovery", async () => {
  using f = fixture("fresh");
  f.policy.rank = (_,offers) => {
    expect(offers.every(row => !("transfer" in row) && Object.isFrozen(row))).toBe(true);
    return [[0,offers.length]];
  };
  const {jobId} = await f.app.command("first");
  await expect(f.app.step(jobId!)).rejects.toThrow("unknown index");
  expect(f.registrations).toEqual([]);
});

test.each(["waiting","absent","conflict"] as const)("a blocked album resumes only from its original checkpoint (%s)", async scenario => {
  using f = fixture("fresh");
  f.services.discover = async () => ["original","remaster"].map(offer);
  f.policy.rank = (_,offers) => offers.map((_,i) => [i]);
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

test("an external withdrawal during observation fences the stale worker instead of parking it", async () => {
  using f = fixture();
  const {jobId,requestId} = await f.app.command("first");
  const observe = f.services.client.inspect;
  f.services.client.inspect = async transfer => {
    const row = await observe(transfer);
    await f.app.command("first","withdraw",{requestId});
    return {...row,complete:false};
  };
  await expect(f.app.tick()).rejects.toBeInstanceOf(LostLease);
  expect(f.app.operation(jobId!)).toMatchObject({status:"cancelled",lease:null});
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(0);
});

test("withdrawal before selection or while waiting for progress cancels without another observation", async () => {
  using f = fixture();
  const { command,step,operation } = f.app;
  const first = await command("first");
  await command("first","withdraw",{requestId:first.requestId});
  expect(operation(first.jobId!).status).toBe("cancelled");
  const next = await command("second");
  const { ensureAdded } = f.services.client;
  f.services.client.ensureAdded = async input => {
    const ref = await ensureAdded(input);
    f.records.get(offer("original").transfer.id)!.complete = false;
    return ref;
  };
  await step(next.jobId!);
  expect(operation(next.jobId!)).toMatchObject({stage:"observe-transfer",status:"waiting"});
  await command("second","withdraw",{requestId:next.requestId});
  expect(operation(next.jobId!).status).toBe("cancelled");
  expect(f.observations).toEqual(["original","original"]);
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(0);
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
  f.policy.rank = (_,offers) => offers.map((_,i) => [i]);
  let interrupt = true;
  f.policy.assess = (item, choice, evidence) => {
    expect(item.active).toBe(original!);
    const name = choice[0]!.externalId;
    if (name === "equal") return {eligibility:"eligible",improvement:"equal"};
    if (name === "remaster" && interrupt) throw new Error("Interrupted before second add");
    if (evidence.phase === "release") return {eligibility:"needs-verification",improvement:"unknown"};
    expect(evidence.files).toEqual([f.disc(name)]);
    return {eligibility:"eligible",improvement:name === "inferior" && item.id.endsWith(":opening") ? "worse" : "better"};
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
  const decisionOwner = JSON.parse(resumed.repo.jobs.getJob(upgrade)!.payload_json!).id;
  const history = resumed.repo.jobs.candidateHistory(upgrade,decisionOwner);
  expect(history.entries.map(entry => entry.key)).toEqual(["release:equal","release:inferior"]);
  expect(history.checkpoint).toMatchObject({key:"release:inferior",position:1,part:0,transferId:"transfer:inferior"});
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

test.each(["cues","formats"])("missing external %s prevents staging a shared recording", async fault => {
  using f = fixture("fresh");
  if (fault === "cues") f.state.cues = 1;
  else f.state.formats = [];
  const {jobId} = await f.app.command("first");
  await expect(f.app.run(jobId!)).rejects.toThrow(fault === "cues"
    ? "Incomplete or ambiguous item coverage" : "Unsupported album track");
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(0);
  expect(f.app.db.query("SELECT id FROM lifecycle_versions").values()).toEqual([]);
  f.app.expectTracks(1,null);
});

test.each(["recording","publisher"])("external %s evidence prevents a listed upgrade from replacing either track", async fault => {
  using f = fixture();
  const first = await f.app.command("first");
  await f.app.run(first.jobId!);
  const [original] = f.published.keys();
  const upgrade = await f.app.command("first","upgrade",{requestId:first.requestId});
  if (fault === "recording") {
    f.state.remasterTag = "original";
    await f.app.run(upgrade.jobId!);
    expect(f.app.db.query(`SELECT DISTINCT reference ->> '$.reason' FROM lifecycle_events
      WHERE event='candidate-rejected' AND reference ->> '$.releaseId'='release:remaster'`).values())
      .toEqual([["not-improved"]]);
  } else {
    f.state.formats = [];
    await expect(f.app.run(upgrade.jobId!)).rejects.toThrow("Unsupported album track");
  }
  expect(f.registrations).toEqual(["original","remaster"]);
  expect([...f.published.keys()]).toEqual([original!]);
  const restarted = f.restart();
  restarted.expectTracks(1,original!);
  expect(restarted.db.query("SELECT id FROM lifecycle_versions").values()).toEqual([[original!]]);
});

test("an unverified upgrade finishes without publishing, leaving room for a future attempt", async () => {
  using f = fixture();
  const {command, run, expectTracks, db} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const [original] = f.published.keys();
  const assess = f.policy.assess;
  f.policy.assess = () => ({eligibility:"needs-verification",improvement:"better"});
  const params = { requestId:first.requestId };
  const upgrade = (await command("first","upgrade",params)).jobId!;
  await run(upgrade);
  expectTracks(1,original!);
  expect(f.published.size).toBe(1);
  expect(db.query("SELECT status FROM lifecycle_acquisitions WHERE reason='upgrade'").values()).toEqual([["finished"]]);
  f.policy.assess = assess;
  const next = (await command("first","upgrade",params)).jobId!;
  expect(next).not.toBe(upgrade);
  await run(next);
  expect(f.published.size).toBe(2);
  expect(f.registrations).toEqual(["original","remaster"]);
});

test("a changed incumbent invalidates an upgrade across restart without publishing it", async () => {
  using f = fixture();
  const {command,run,db} = f.app;
  const first = await command("first");
  await run(first.jobId!);
  const upgrade = (await command("first","upgrade",{requestId:first.requestId})).jobId!;
  await interruptAfterStage(f.app,upgrade);
  expect(f.app.operation(upgrade).stage).toBe("verify");
  db.run("DELETE FROM lifecycle_publications WHERE item_id=? AND status='active'", [itemIds[0]!]);
  await expect(f.restart().run(upgrade)).rejects.toThrow("Candidate comparison baseline changed");
  expect(f.published.size).toBe(1);
});

test("an unbound album job blocks withdrawal and grace scheduling until ownership is restored", async () => {
  using f = fixture("fresh");
  const { db, command, rpc, repo, operation, expectTracks } = f.app;
  const { requestId, jobId } = await command("first");
  const before = operation(jobId!);
  const { acquisition_id } = db.query<{acquisition_id:string},[number]>(
    "SELECT acquisition_id FROM jobs WHERE id=?").get(jobId!)!;
  db.run("UPDATE jobs SET acquisition_id=NULL WHERE id=?", [jobId]);
  expect((await rpc("first","withdraw",{requestId})).error).toBeDefined();
  expectTracks(1,null);
  expect(operation(jobId!)).toEqual(before);
  expect(repo.jobs.listJobsByType("item_lifecycle")).toHaveLength(1);
  db.run("UPDATE jobs SET acquisition_id=? WHERE id=?", [acquisition_id,jobId]);
  const app = f.restart();
  const retire = await app.command("first","withdraw",{requestId});
  expect(app.operation(jobId!).status).toBe("cancelled");
  expect(app.operation(retire.jobId!).due_ms).toBeGreaterThan(Date.now() + 29 * day * 1000);
  app.expectTracks(0,null);
});

test("only the last withdrawal cancels a staged upgrade and neither unpublishes the disc", async () => {
  using f = fixture();
  const { command, db, repo, run, expectTracks } = f.app;
  const first = await command("first");
  const second = await command("second");
  await run(first.jobId!);
  const upgrade = await command("first", "upgrade", { requestId: first.requestId });
  f.state.missingEncore = true;
  await expect(run(upgrade.jobId!)).rejects.toThrow("Publication not verified");
  const [original, staged] = f.published.keys();

  expect((await command("first", "withdraw", { requestId: first.requestId })).jobId).toBeNull();
  expectTracks(1, original!, staged!);
  const status = () => db.query("SELECT status FROM lifecycle_acquisitions WHERE reason='upgrade'").values();
  expect(status()).toEqual([["open"]]);
  expect((await command("second", "withdraw", { requestId: second.requestId })).jobId).toEqual(expect.any(Number));
  expect(repo.jobs.getJobStatus(upgrade.jobId!)).not.toBe("cancelled");
  expectTracks(0, original!, staged!);
  await run(upgrade.jobId!);
  expect([...f.published.keys()]).toEqual([original!]);
  expect(status()).toEqual([["cancelled"]]);
  expectTracks(0, original!);
  expect(f.removals).toEqual([]);
});

test("lost publish reply and partial withdrawal reconcile just the abandoned track on restart", async () => {
  using f = fixture();
  const first = await f.app.command("first");
  f.services.families[0]!.resolve = async () => ({ workId,items:[tracks[0]!] });
  await f.app.command("second");
  const publish = f.services.publish;
  f.services.publish = async (version,coverage) => {
    await publish(version,coverage);
    await f.app.command("first","withdraw",{requestId:first.requestId});
    throw new Error("Lost publication response");
  };
  await f.app.step(first.jobId!);
  expect(f.app.operation(first.jobId!)).toMatchObject({ status: "ready", failures: 0 });
  const [staged] = f.published.keys();
  expect(await f.services.submitted(staged!, itemIds)).toEqual(itemIds);
  expect(f.app.db.query("SELECT status FROM lifecycle_publications").values()).toEqual([["staged"], ["staged"]]);
  const retract = f.services.retract;
  let calls = 0;
  f.services.retract = async (version,ids) => {
    calls++;
    expect(ids).toEqual([tracks[1]!.id]);
    await retract(version,ids);
    throw new Error("Lost retraction response");
  };
  await expect(f.restart().run(first.jobId!)).rejects.toThrow("Lost retraction response");
  await f.restart().run(first.jobId!);
  expect(calls).toBe(1);
  expect([...f.published.values()][0]?.map(row => row.itemId)).toEqual([tracks[0]!.id]);
  expect(f.removals).toEqual([]);
});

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

test("a successful retraction response is not proof of absence", async () => {
  using f = fixture();
  const first = await f.app.command("first");
  f.state.missingEncore = true;
  await expect(f.app.run(first.jobId!)).rejects.toThrow("Publication not verified");
  const staged = [...f.published.keys()][0]!;
  await f.app.command("first","withdraw",{requestId:first.requestId});
  const retract = f.services.retract;
  f.services.retract = async () => {};
  await expect(f.app.run(first.jobId!)).rejects.toThrow("Retraction not verified");
  f.app.expectTracks(0,null,staged);
  f.services.retract = retract;
  const app = f.restart();
  await app.run(first.jobId!);
  app.expectTracks(0,null);
  expect(f.published.size).toBe(0);
});

for (const layout of ["fresh","converted"] as const)
test("a changed staged file cannot inherit an earlier publication proof across restart: "+layout,async () => {
  using f = fixture(layout);
  const request = await f.app.command("first");
  const verify = f.services.verify;
  f.services.verify = async (version,coverage) => {
    const visible = await verify(version,coverage);
    const disc = f.disc("original");
    expect(f.app.db.run("UPDATE lifecycle_files SET path=? WHERE id=?",[disc.path+".changed",disc.id]).changes).toBe(1);
    return visible;
  };
  await expect(f.app.run(request.jobId!)).rejects.toThrow("Publication changed");
  const [staged] = f.published.keys();
  f.app.expectTracks(1,null,staged);
  f.services.verify = verify;
  const app = f.restart();
  await expect(app.run(request.jobId!)).rejects.toThrow("Publication changed");
  app.expectTracks(1,null,staged);
  const disc = f.disc("original");
  app.db.run("UPDATE lifecycle_files SET path=? WHERE id=?",[disc.path,disc.id]);
  await app.run(request.jobId!);
  app.expectTracks(1,staged!);
  expect(f.registrations).toEqual(["original"]);
});

for (const layout of ["fresh", "converted"] as const)
test("indexing an album parks until the publisher confirms the remaining track after restart: " + layout, async () => {
  using f = fixture(layout);
  const first = await f.app.command("first");
  const job = first.jobId!;
  f.services.families[0]!.resolve = async () => ({workId, items:[tracks[0]!]});
  await f.app.command("second");
  const verify = f.services.verify;
  f.services.verify = async () => "pending" as const;
  await f.app.step(job);
  const parked = f.app.operation(job);
  expect(parked).toMatchObject({stage:"verify-publication", status:"waiting", lease:null, failures:0});
  const [staged] = f.published.keys();
  expect(f.app.repo.operations.signalPublications("plex:",true)).toBe(0);
  await f.app.command("first","withdraw",{requestId:first.requestId});
  const app = f.restart();
  expect(app.repo.operations.signalPublications("publication:" + staged)).toBe(1);
  expect(await app.tick()).toBe(true);
  expect(app.operation(job)).toMatchObject({status:"waiting", failures:0});
  expect(JSON.parse(app.operation(job).state_json!).window.deadline).toBe(JSON.parse(parked.state_json!).window.deadline);
  expect(f.published.get(staged!)?.map(row => row.itemId)).toEqual([tracks[0]!.id]);
  f.services.verify = verify;
  await app.run(job);
  expect(f.registrations).toEqual(["original"]);
  expect(app.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active'").values()).toEqual([[tracks[0]!.id]]);
});

test("a batch acknowledgement cannot stand in for the verified track IDs", async () => {
  using f = fixture();
  const first = await f.app.command("first");
  // Simulate a service returning a malformed acknowledgement over the wire.
  Reflect.set(f.services, "verify", async () => true);
  await expect(f.app.run(first.jobId!)).rejects.toThrow("Publication not verified");
  f.app.expectTracks(1,null,[...f.published.keys()][0]!);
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

test("a confirmed defect during verification prevents activation but does not block cleanup", async () => {
  using f = fixture();
  const first = await f.app.command("first");
  const verify = f.services.verify;
  f.services.verify = async (version,coverage) => {
    const visible = await verify(version,coverage);
    blockRelease(f.app.repo);
    return visible;
  };
  await expect(f.app.run(first.jobId!)).rejects.toThrow("confirmed defective release");
  f.app.expectTracks(1,null,[...f.published.keys()][0]!);
  await f.app.command("first","withdraw",{requestId:first.requestId});
  await f.restart().run(first.jobId!);
  expect(f.published.size).toBe(0);
});

test("a shared pack survives partial withdrawal and publishes only the remaining listener's track", async () => {
  using f = fixture();
  const { command, run, db } = f.app;
  const first = await command("first");
  await interruptAfterStage(f.app,first.jobId!);
  f.services.families[0]!.resolve = async () => ({ workId,items:[tracks[0]!] });
  const second = await command("second");
  expect(second.jobId).toBe(first.jobId);
  await command("first","withdraw",{ requestId:first.requestId });
  await run(first.jobId!);
  expect(f.registrations).toEqual(["original"]);
  expect([...f.published.values()][0]?.map(row => row.itemId)).toEqual([tracks[0]!.id]);
  expect(db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([[tracks[0]!.id]]);
  expect(db.query("SELECT item_id FROM lifecycle_version_files ORDER BY item_id").values()).toEqual(itemIds.map(id => [id]));
  expect((await command("second")).jobId).toBeNull();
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

test("an interrupted batch retries only the item confirmed absent at the publisher", async () => {
  using f = fixture();
  const { jobId } = await f.app.command("first");
  const publish = f.services.publish;
  const submitted = f.services.submitted;
  const calls: string[][] = [];
  f.services.publish = async (version,coverage) => {
    calls.push(coverage.map(row => row.itemId));
    if (calls.length === 1) {
      await publish(version,coverage.slice(0,1));
      throw new Error("Interrupted batch");
    }
    await publish(version,coverage);
  };
  await expect(f.app.run(jobId!)).rejects.toThrow("Interrupted batch");
  const app = f.restart();
  f.services.submitted = async () => { throw new Error("Publisher unreachable"); };
  await expect(app.run(jobId!)).rejects.toThrow("Publisher unreachable");
  expect(calls).toEqual([itemIds]);
  f.services.submitted = submitted;
  await app.run(jobId!);
  expect(calls).toEqual([itemIds,itemIds.slice(1)]);
  app.expectTracks(1,[...f.published.keys()][0]!);
});

test("lost publish response and partial visibility reconcile across restart without republishing", async () => {
  using f = fixture();
  const { jobId } = await f.app.command("first");
  const publish = f.services.publish;
  let calls = 0;
  f.services.publish = async (...args) => {
    calls++;
    await publish(...args);
    throw new Error("Lost publish response");
  };
  await expect(f.app.run(jobId!)).rejects.toThrow("Lost publish response");
  f.state.missingEncore = true;
  const app = f.restart();
  await expect(app.run(jobId!)).rejects.toThrow("Publication not verified");
  f.state.missingEncore = false;
  await app.run(jobId!);
  expect(calls).toBe(1);
  app.expectTracks(1,[...f.published.keys()][0]!);
});

test("a changed command while observing a transfer cannot authorize registration", async () => {
  using f = fixture();
  const {jobId} = await f.app.command("first");
  f.services.client.inspect = async () => {
    f.app.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.action','reuse') WHERE id=?", [jobId]);
    throw new TorrentNotFoundError();
  };
  await expect(f.app.run(jobId!)).rejects.toThrow("Mismatched job acquisition");
  expect(f.registrations).toEqual([]);
  expect(f.published.size).toBe(0);
});

test("a mismatched job link or checkpoint cannot register a different transfer", async () => {
  using f = fixture();
  const { db, command, run, operation } = f.app;
  const { jobId } = await command("first");
  const [attempt] = db.query("SELECT id FROM lifecycle_acquisitions").values()[0]!;
  db.run("UPDATE jobs SET acquisition_id=NULL WHERE id=?",[jobId]);
  await expect(run(jobId!)).rejects.toThrow("Mismatched job acquisition");
  expect(f.observations).toEqual([]);
  db.run("UPDATE jobs SET acquisition_id=? WHERE id=?",[attempt!,jobId]);
  f.state.interrupt = true;
  await expect(run(jobId!)).rejects.toThrow("Lost register response");
  db.run("UPDATE operations SET state_json=? WHERE id=?",
    [JSON.stringify({v:1,choice:offer("remaster")}),operation(jobId!).id]);
  await expect(run(jobId!)).rejects.toThrow("Mismatched selection checkpoint");
  expect(f.observations).toEqual(["original"]);
  expect(f.registrations).toEqual(["original"]);
});

test.each(["still wanted", "opening returns", "encore withdrawn later"])(
  "independent tracks in one album have separate retirement clocks (%s)", async scenario => {
    using f = fixture("fresh");
    const { command, run, operation, db, repo } = f.app;
    const family = f.services.families[0]!;
    family.resolve = async catalogId => ({ workId, items: tracks.filter(track => track.id === workId + ":track:" + catalogId) });
    f.policy.rank = (scope, offers) => offers.flatMap((candidate,i) =>
      candidate.externalId === (scope.items[0]!.id === tracks[0]!.id ? "original" : "remaster") ? [[i]] : []);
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

test("a wanted track protects its shared pack after the album request's grace expires", async () => {
  using f = fixture("fresh");
  const { command, run, db, repo } = f.app;
  const first = await command("first");
  await run(first.jobId!);
  f.services.families[0]!.resolve = async () => ({ workId, items: [tracks[1]!] });
  expect((await command("second")).jobId).toBeNull();
  const { jobId } = await command("first", "withdraw", { requestId: first.requestId });
  expireGrace(db, 1);
  f.state.seedSeconds = 30 * day;
  expect(repo.itemJobs.retirement.candidates(workId)).toEqual([]);
  if (jobId !== null) await run(jobId);
  expect(f.removals).toEqual([]);
  expect(f.records.has("transfer:original")).toBe(true);
  expect(repo.itemJobs.store.item(tracks[1]!.id)).toMatchObject({ claims: 1, active: [...f.published.keys()][0] });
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

test("demand returning during grace prevents the queued retirement even after the old withdrawal expires", async () => {
  using f = fixture();
  const { original, retireId } = await withdrawOriginal(f);
  expect((await f.app.command("first")).jobId).toBeNull();
  expireGrace(f.app.db, 1);
  await f.app.run(retireId);
  f.app.expectTracks(1, original);
  expect(f.removals).toEqual([]);
  expect(f.records.has(offer("original").transfer.id)).toBe(true);
  expect(f.app.db.query("SELECT * FROM lifecycle_events WHERE event IN ('retiring','retired')").all()).toEqual([]);
});

test("restart halfway through upgrade assessment keeps both tracks live and reuses the registered disc", async () => {
  using f = fixture();
  const first = await f.app.command("first");
  await f.app.run(first.jobId!);
  const [original] = f.published.keys();
  const upgrade = await f.app.command("first", "upgrade", { requestId: first.requestId });
  const assess = f.policy.assess;
  const inspected = new Set<string>();
  f.policy.assess = (item, choice, evidence, facts) => {
    if (evidence.phase === "imported") {
      inspected.add(item.id);
      if (inspected.size === 2) throw new Error("Interrupted inspection");
    }
    return assess(item, choice, evidence, facts);
  };
  await expect(f.app.run(upgrade.jobId!)).rejects.toThrow("Interrupted inspection");
  f.app.expectTracks(1, original!);
  expect(f.published.size).toBe(1);
  expect(f.registrations).toEqual(["original", "remaster"]);

  f.policy.assess = assess;
  f.services.discover = async () => { throw new Error("Unexpected second search"); };
  const app = f.restart();
  await app.run(upgrade.jobId!);
  expect(f.registrations).toEqual(["original", "remaster"]);
  const remaster = [...f.published.keys()].find(key => key !== original);
  expect(f.published.get(remaster!)).toEqual(itemIds.map(itemId => ({ itemId, files: [f.disc("remaster")] })));
  app.expectTracks(1, remaster!);
});

test("partial disc coverage is rejected before staging or publication and can be retried", async () => {
  using f = fixture();
  f.state.cues = 1;
  const { jobId } = await f.app.command("first");
  await expect(f.app.run(jobId!)).rejects.toThrow("Incomplete or ambiguous item coverage");
  f.app.expectTracks(1, null);
  expect(f.app.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);
  expect(f.app.db.query("SELECT id FROM lifecycle_files").all()).toEqual([]);
  expect(f.published.size).toBe(0);

  f.state.cues = tracks.length;
  await f.app.run(jobId!);
  expect(f.registrations).toEqual(["original"]);
  expect(f.published.size).toBe(1);
  const [original] = f.published.keys();
  f.app.expectTracks(1, original!);
});

test.each([1, 2])("a staged album cannot retract after losing %i live request memberships on restart", async count => {
  using f = fixture("converted");
  const first = await f.app.command("first");
  const second = await f.app.command("second");
  const job = first.jobId!;
  const verify = f.services.verify;
  f.services.verify = async () => "pending" as const;
  await f.app.step(job);
  expect(f.app.operation(job)).toMatchObject({ stage: "verify-publication", status: "waiting" });
  const [staged] = f.published.keys();
  await f.app.command("first", "withdraw", { requestId: first.requestId });
  f.app.expectTracks(1, null, staged!);

  // The withdrawal was valid. Only the surviving listener's membership proof is lost.
  const lost = itemIds.slice(0, count);
  for (const item of lost)
    expect(f.app.db.run("DELETE FROM lifecycle_request_items WHERE id=? AND item_id=?", [second.requestId, item]).changes).toBe(1);
  f.services.verify = verify;
  const app = f.restart();
  await expect(app.step(job)).rejects.toThrow("Incomplete acquisition authorization");
  expect(await f.services.submitted(staged!, itemIds)).toEqual(itemIds);
  expect(app.db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["open"]]);

  for (const item of lost)
    app.db.run("INSERT INTO lifecycle_request_items(id,item_id) VALUES(?,?)", [second.requestId, item]);
  app.expectTracks(1, null, staged!);
  await app.run(job);
  app.expectTracks(1, staged!);
  expect(f.registrations).toEqual(["original"]);
});

test("partial withdrawal revives a failed album publisher for the surviving listener after restart", async () => {
  using f = fixture("converted");
  const first = await f.app.command("first");
  const job = first.jobId!;
  f.services.families[0]!.resolve = async () => ({ workId, items: [tracks[0]!] });
  expect((await f.app.command("second")).jobId).toBe(job);
  f.app.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [job]);
  f.state.missingEncore = true;
  await expect(f.app.run(job)).rejects.toThrow("Publication not verified");
  expect(f.app.operation(job)).toMatchObject({ stage: "verify-publication", status: "failed" });
  const [staged] = f.published.keys();
  expect(await f.services.submitted(staged!, itemIds)).toEqual(itemIds);
  const retire = await f.app.command("first", "withdraw", { requestId: first.requestId });

  // No new request or forced deadline: withdrawal alone must wake the original writer.
  const app = f.restart();
  expect(await app.tick()).toBe(true);
  expect(app.repo.jobs.getJobStatus(job)).toBe("succeeded");
  expect(await f.services.submitted(staged!, itemIds)).toEqual([tracks[0]!.id]);
  expect(app.db.query("SELECT item_id,status,version_id FROM lifecycle_publications").values())
    .toEqual([[tracks[0]!.id, "active", staged!]]);
  f.state.seedSeconds = 30 * day;
  expireGrace(app.db, 1);
  await app.run(retire.jobId!);
  expect(f.registrations).toEqual(["original"]);
  expect(f.removals).toEqual([]);
});

test("last withdrawal during album verification survives restart without spending a retry", async () => {
  using f = fixture("converted");
  const first = await f.app.command("first");
  const job = first.jobId!;
  f.app.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [job]);
  let checkpoint = "";
  const verify = f.services.verify;
  f.services.verify = async (version, coverage) => {
    checkpoint = f.app.operation(job).state_json!;
    const visible = await verify(version, coverage);
    await f.app.command("first", "withdraw", { requestId: first.requestId });
    return visible;
  };
  await f.app.step(job);
  f.services.verify = verify;
  expect(f.app.operation(job)).toMatchObject({ stage:"verify-publication", status: "ready", failures: 0 });
  const prior = JSON.parse(checkpoint);
  expect(JSON.parse(f.app.operation(job).state_json!)).toEqual({...prior,window:{...prior.window,scanAt:0}});
  const [staged] = f.published.keys();
  f.app.expectTracks(0, null, staged!);
  expect(await f.services.submitted(staged!, itemIds)).toEqual(itemIds);

  const app = f.restart();
  expect(await app.tick()).toBe(true);
  expect(app.repo.jobs.getJobStatus(job)).toBe("succeeded");
  app.expectTracks(0, null);
  expect(app.db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["cancelled"]]);
  expect(f.published.size).toBe(0);
  expect(f.registrations).toEqual(["original"]);
  expect(f.removals).toEqual([]);
});

test("album admission resumes failed upgrade retraction despite an active original", async () => {
  using f = fixture();
  const first = await f.app.command("first");
  await f.app.run(first.jobId!);
  const owner = { requestId: first.requestId };
  const job = (await f.app.command("first", "upgrade", owner)).jobId!;
  f.state.missingEncore = true;
  await expect(f.app.run(job)).rejects.toThrow("Publication not verified");
  const [original, remaster] = f.published.keys();
  await f.app.command("first", "withdraw", owner);
  f.app.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [job]);
  const retract = f.services.retract;
  f.services.retract = async (version, ids) => {
    await retract(version, ids);
    throw new Error("Lost retraction response");
  };
  await expect(f.app.step(job)).rejects.toThrow("Lost retraction response");
  const { id } = f.app.operation(job);
  expect(f.app.operation(job).status).toBe("failed");
  f.app.expectTracks(0, original!, remaster!);

  const app = f.restart();
  f.state.missingEncore = false;
  f.services.retract = retract;
  expect((await app.command("second")).jobId).toBe(job);
  expect(app.operation(job)).toMatchObject({ id, status: "ready" });
  app.expectTracks(1, original!, remaster!);
  await app.run(job);
  app.expectTracks(1, remaster!);
  expect(f.registrations).toEqual(["original", "remaster"]);
});

test("returning album demand revives a terminally failed staged publisher after withdrawal", async () => {
  using f = fixture("converted");
  const first = await f.app.command("first");
  const job = first.jobId!;
  f.app.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?", [job]);
  f.state.missingEncore = true;
  await expect(f.app.run(job)).rejects.toThrow("Publication not verified");
  expect(f.app.operation(job)).toMatchObject({ stage: "verify-publication", status: "failed" });
  const [staged] = f.published.keys();
  const retire = await f.app.command("first", "withdraw", { requestId: first.requestId });
  f.app.expectTracks(0, null, staged!);

  const app = f.restart();
  f.state.missingEncore = false;
  expect((await app.command("second")).jobId).toBe(job);
  expect(app.operation(job).status).not.toBe("failed");
  await app.run(job);
  expireGrace(app.db, 1);
  await app.run(retire.jobId!);
  app.expectTracks(1, staged!);
  expect(f.registrations).toEqual(["original"]);
  expect(f.removals).toEqual([]);
});
