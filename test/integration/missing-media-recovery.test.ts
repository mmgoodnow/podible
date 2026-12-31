import { traceFixture } from "../fixtures/engine-history";
import { fileLocations } from "../../src/media/file-locations";
import { ownership } from "../../src/db/lifecycle/ownership";
import { previewSweep } from "@podible/lifecycle/engine-decision";
import { readManagedObject } from "../../src/media/managed-object";
import { videoProviders } from "../fixtures/video-providers";
import { forMovieAdmission, forMovieRequestView, forRecoveryService } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { RecoveryService } from "../../src/media/recovery";
import { queueMovieAcquisition, movieRequestView } from "../../src/movies/service";
import { testWorker } from "../fixtures/native-worker";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";

const cases={
  dangling:"a dangling seed link does not count as surviving media",
  absent:"losing the object and its projection rechecks exactly one registration",
  background:"scheduled recovery reopens confirmed loss once and restores playback",
  changed:"a same-size replacement cannot prove ownership or loss",
  protected:"an unavailable volume does not authorize another download",
  projection:"a sealed original registration regains its missing link and resumes after a piece check",
  stale:"stale completion after loss does not repeat the recheck",
  occupied:"a foreign partial file prevents writable recovery",
};
for (const [mode,name] of Object.entries(cases)) test(name, async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "missing-movie-")));
  const db = new Database(path.join(root, "app.sqlite")); initializeApplication(db);
  const repo = testStores(traceFixture(db)), settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = root; settings.movies.plexViewPath = "/fixture/movies";
  repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "loss", username: "loss", isAdmin: true });
  const requested = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
  const fixture = createFixtureMovieServices(root);
  using ports = videoProviders({ movie: fixture.services }); fixture.addOffer("only-release", 1280);
  const {client}=fixture.services;
  let projected=false, paused=false, verified=false;
  if (mode==="projection") {
    const inspect=client.inspect.bind(client);
    Object.assign(client.capabilities,{canonicalDownloads:true,readOnlySeeding:true});
    client.inspect=async ref=>{
      const row=await inspect(ref);
      return {...row,seedOnly:projected,verifiedBytes:row.bytesDone!,uncheckedBytes:0,
        ...(paused && {state:"inactive" as const})};
    };
    client.sealDownload=async(ref,guard)=>{ guard!(await client.inspect(ref)); projected=true; };
    client.quiesce=async(ref,guard)=>{ guard!(await client.inspect(ref)); paused=true; };
    client.recheck=async(ref,guard)=>{
      guard!(await client.inspect(ref));
      expect(paused).toBe(true);
      fixture.stats.rechecks++;
      verified=true;
    };
    client.resumeSeedOnly=async(ref,guard)=>{
      guard!(await client.inspect(ref));
      expect(verified).toBe(true);
      paused=false;
    };
  }
  const runtime = await testWorker({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services,
    stewardshipAdapters:{connection:null,retirement:{daemon:null}}, onLog() {} });
  const until = async (check: () => boolean) => {
    const deadline = Date.now() + 10000;
    while (!check()) { await runtime.reconcile(); if (Date.now() > deadline) throw new Error("Recovery runtime timed out"); await Bun.sleep(15); }
  };
  try {
    const initial = queueMovieAcquisition(forMovieAdmission(repo), requested.targetId, "initial").acquisition;
    await until(() => repo.operations.get("acquisition:movie:"+initial.id)?.status === "done");
    const oldId = repo.movies.target(requested.targetId)!.active_version_id!, old = repo.movies.version(oldId)!;
    const file=old.files[0]!;
    const contentRoot=path.join(root,"objects"), canonical=path.join(contentRoot,file.relativePath);
    const receipt=readManagedObject(contentRoot,canonical)!;
    const scan=async()=>{
      const job=repo.jobs.schedule({type:mode==="projection"?"torrent_stewardship_collect":"movie_reconcile",maxAttempts:1});
      await until(()=>repo.jobs.getJobStatus(job.id)==="succeeded");
    };
    expect(receipt.presence).toBe("present");
    expect(await fs.readlink(receipt.source)).toBe(canonical);
    const id="managed:"+file.id;
    const graph=ownership(db,fileLocations,{files:[id],owners:[{item:"movie:1",version:"movie:"+oldId}]});
    expect(graph.nodes.filter(n=>n.location).map(n=>[n.location?.role,n.location?.presence])).toEqual([
      ["object","present"],["projection","present"],
    ]);
    expect(previewSweep(graph,[{kind:"file",id}],[{kind:"item",id:"movie:1"}],new Date().toISOString())).toEqual([]);
    if (mode==="projection") {
      expect(projected).toBe(true);
      await fs.unlink(receipt.source);
      await scan();
      expect(await fs.readlink(receipt.source)).toBe(canonical);
      expect(verified).toBe(true);
      expect(paused).toBe(false);
      await scan();
      expect(fixture.stats).toMatchObject({snatches:1,rechecks:1,searches:1});
      expect(db.query("SELECT decision->>'$.effects[0].action.kind' FROM engine_trace WHERE target LIKE 'transfer-layout:%' ORDER BY id").values().flat().filter(Boolean))
        .toEqual(["stop-transfer","repair-view","recheck-transfer","resume-transfer"]);
      expect(repo.movies.target(requested.targetId)!.active_version_id).toBe(oldId);
      return;
    }
    if (mode==="protected") {
      await fs.rename(contentRoot,contentRoot+".offline");
      await scan();
      await fs.rename(contentRoot+".offline",contentRoot);
      expect(repo.movies.target(requested.targetId)!.active_version_id).toBe(oldId);
      expect(fixture.stats.rechecks).toBe(0);
      return;
    }
    if (mode==="changed") {
      const bytes=await fs.readFile(canonical);
      await fs.rename(canonical,canonical+".saved");
      await fs.writeFile(canonical,Buffer.alloc(bytes.length));
      await scan();
      expect(repo.movies.target(requested.targetId)!.active_version_id).toBe(oldId);
      expect(fixture.stats.rechecks).toBe(0);
      expect(await fs.readFile(canonical+".saved")).toEqual(bytes);
      const service=new RecoveryService(forRecoveryService(repo));
      expect(service.preview({targets:[{namespace:"movie-target",id:String(requested.targetId)}]}).resources[0])
        .toMatchObject({action:"blocked",canonical:{state:"unknown"}});
      return;
    }
    await fs.unlink(canonical);
    if (mode==="occupied") {
      const conflict=receipt.source+".part";
      await fs.writeFile(conflict,"foreign",{flag:"wx"});
      await scan();
      await until(()=>repo.movies.acquisitions(requested.targetId).length===2);
      await runtime.reconcile();
      expect(fixture.stats.rechecks).toBe(0);
      expect(await fs.readFile(conflict,"utf8")).toBe("foreign");
      expect(await fs.readlink(receipt.source)).toBe(canonical);
      return;
    }
    if (mode==="stale") {
      const recheck=client.recheck.bind(client);
      const inspect=client.inspect.bind(client);
      let stale=0;
      client.recheck=async (ref,guard)=>{ await recheck(ref,guard); stale=2; };
      client.inspect=async ref=>{
        const row=await inspect(ref);
        return stale-- > 0 ? {...row,complete:true} : row;
      };
    }
    if (mode==="background") {
      await scan();
      await until(()=>!!repo.movies.target(requested.targetId)!.active_version_id);
      expect(repo.movies.target(requested.targetId)!.active_version_id).not.toBe(oldId);
      expect(fixture.stats.rechecks).toBe(1);
      expect(fixture.stats.snatches).toBe(1);
      await scan();
      expect(repo.movies.acquisitions(requested.targetId)).toHaveLength(2);
      return;
    }
    if (mode==="absent") for (const download of repo.movies.downloads(requested.targetId)) {
      const ref = { clientId: download.client_id, nativeId: download.native_id };
      for (const file of await fixture.services.client.files(ref)) await fs.unlink(file.path);
    }
    const service = new RecoveryService(forRecoveryService(repo)), key = { namespace: "movie-target" as const, id: String(requested.targetId) };
    const preview = service.preview({ targets: [key] }).resources[0]!;
    expect(preview.action).toBe("queue-acquisition");
    const command = { operationId: randomUUID(), targets: [{ key, expectedRevision: preview.revision, action: "queue-acquisition" as const }] };
    const result = service.recover(command);
    expect(movieRequestView(forMovieRequestView(repo), requested.requestId).available).toBe(false);
    expect(repo.movies.target(requested.targetId)!.active_version_id).toBeNull();
    expect(result.results[0]!.acquisitionIds).toHaveLength(1);
    const keyId = "acquisition:"+result.results[0]!.acquisitionIds![0]!;
    await until(() => repo.operations.get(keyId)?.status === "done");
    expect(db.query("SELECT count(*) FROM engine_trace WHERE decision->>'$.effects[0].action.kind'='recheck-transfer'").values()).toEqual([[1]]);
    const nextId = repo.movies.target(requested.targetId)!.active_version_id!, next = repo.movies.version(nextId)!;
    expect(nextId).not.toBe(oldId);
    expect(next.facts).toEqual(old.facts);
    expect(next.files[0]!.id).not.toBe(old.files[0]!.id);
    expect(await fs.readFile(path.join(root, "objects", next.files[0]!.relativePath), "utf8")).toContain("synthetic movie bytes");
    expect(movieRequestView(forMovieRequestView(repo), requested.requestId).available).toBe(true);
    expect(repo.movies.requests(user.id).map(request => request.id)).toEqual([requested.requestId]);
    expect(service.recover(command)).toEqual(result);
    expect(fixture.stats.snatches).toBe(1);
    expect(fixture.stats.removals).toBe(0);
    // A dangling projection contains no surviving bytes.
    expect(fixture.stats.rechecks).toBe(1);
  } finally { await runtime.stop(); db.close(); await fs.rm(root, { recursive: true, force: true }); }
}, 15000);
