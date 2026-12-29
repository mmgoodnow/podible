import { forMovieAdmission } from "../fixtures/inputs";
import { storesForJobs } from "../fixtures/stores";
import { queueMovieAcquisition } from "../../src/movies/service";
import { expect, spyOn, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { crossSeedCommandHash } from "../../src/media/cross-seed-state";
import { fixture } from "../fixtures/cross-seed-monitor";

test("scheduled monitoring blacklists an exact candidate/plan before record-only removal and preserves sources", async () => {
  const f = await fixture();
  let payloadReads = 0;
  const open = fs.open.bind(fs), guarded = spyOn(fs, "open").mockImplementation(async (...args) => {
    const handle = await open(...args);
    return args[0] === f.source ? new Proxy(handle, { get(target, key) {
      if (key === "read" || key === "readFile") return () => { payloadReads++; throw new Error("Payload reads forbidden"); };
      const value = Reflect.get(target, key, target); return typeof value === "function" ? value.bind(target) : value;
    } }) : handle;
  });
  try {
    const remove = f.client.removeRecord;
    f.client.removeRecord = async ref => {
      expect(f.repo.crossSeed.isIncompatible(f.ref.nativeId, f.plan.id)).toBe(true);
      expect(f.repo.crossSeed.receipt(f.command.operationId)!.outcome?.kind).toBe("incompatible");
      await remove(ref);
    };
    await f.collect(); await f.collect();
    expect(f.counts()).toEqual({ stops: 1, removals: 1 });
    expect(f.repo.reuse.reuseTorrent(f.ref)).toBeNull();
    expect(f.repo.crossSeed.optimisticRegistration(f.command.operationId)!.status).toBe("removed");
    expect(f.repo.crossSeed.isIncompatible(f.ref.nativeId, "b".repeat(64))).toBe(false);
    expect(payloadReads).toBe(0);
    guarded.mockRestore();
    expect(await fs.readFile(f.source)).toEqual(f.bytes);
  } finally { guarded.mockRestore(); await f.close(); }
});

test.each(["monitoring","removing"])("a failed stop protects seed files and admission until confirmed absent (restarted while %s)", async status => {
  const f = await fixture();
  try {
    if (status === "removing") f.repo.crossSeed.markIncompatible(f.ref.nativeId, f.plan.id, "mismatch", f.command.operationId);
    await f.restart();
    const receipt = f.repo.crossSeed.receipt(f.command.operationId)!;
    expect(f.db.query("SELECT file_id FROM lifecycle_seed_files WHERE seeded_at IS NULL").values()).toEqual([["managed:source"]]);
    if (status === "monitoring") f.repo.crossSeed.recordOutcome(receipt,receipt.outcome!,["source"]);
    const links = () => f.db.query("SELECT file_id FROM lifecycle_transfer_files").values();
    const identity = { clientId:f.ref.clientId, infoHash:f.ref.nativeId };
    const stop = f.client.quiesce;
    f.client.quiesce = async () => { throw new Error("interrupted stop"); };
    await f.collect();
    await f.restart();
    expect(f.repo.crossSeed.optimisticRegistration(f.command.operationId)?.status).toBe("removing");
    expect(links()).toEqual([["managed:source"]]);
    expect(() => f.repo.registrations.assertWritable(identity)).toThrow("admission is blocked");
    f.client.quiesce = stop;
    f.loseAck();
    await f.collect();
    await f.restart();
    expect(links()).toEqual([["managed:source"]]);
    await f.collect();
    expect(f.counts()).toEqual({stops:1,removals:1});
    expect(links()).toEqual([]);
    expect(f.repo.registrations.state(identity).users).toEqual([]);
  } finally { await f.close(); }
});


test.each(["planId","infoHash","torrentId"] as const)("a conflicting %s on restart blocks seed controls", async field => {
  const f = await fixture();
  try {
    const id = f.command.operationId;
    const receipt = f.repo.crossSeed.receipt(id)!;
    expect(f.repo.crossSeed.ownsOptimisticRegistration(id)).toBe(true);
    f.db.run("UPDATE lifecycle_reuse_operations SET value_json=? WHERE operation_id=?",
      [JSON.stringify({...receipt,outcome:{...receipt.outcome,[field]:field==="torrentId" ? 998 : "b".repeat(field==="planId"?64:40)}}),id]);
    await f.restart();
    expect(f.repo.crossSeed.ownsOptimisticRegistration(id)).toBe(false);
    await f.collect();
    expect(f.counts()).toEqual({stops:0,removals:0});
  } finally { await f.close(); }
});

test("a protected seed with a lost link is rechecked and resumes across a worker restart", async () => {
  const f=await fixture();
  try {
    const file=path.join(f.root,"downloads",f.location.relativePath,"episode.mkv");
    const digest="c".repeat(64);
    f.repo.crossSeed.bindRegistrationDigest(f.command.operationId,digest);
    const base=await f.client.inspect(f.ref);
    let verified=false,checking=false,started=false,rechecks=0;
    f.client.inspect=async()=>({...base,registrationDigest:digest,downloadedEver:0,
      state:checking?"checking":started?"seeding":"inactive",complete:verified,
      verifiedBytes:verified?f.bytes.length:0,uncheckedBytes:0,
      errorKind:verified?null:"storage",integrityError:null});
    f.client.recheck=async(ref,guard)=>{
      guard!(await f.client.inspect(ref));
      expect(await fs.readlink(file)).toBe(f.source);
      checking=true;
      rechecks++;
    };
    f.client.resumeSeedOnly=async(ref,guard)=>{
      guard!(await f.client.inspect(ref));
      expect(verified).toBe(true);
      started=true;
    };
    await fs.unlink(file);
    await f.collect();
    expect(rechecks).toBe(1);
    expect(await fs.readlink(file)).toBe(f.source);
    expect(started).toBe(false);
    await f.restart();
    await f.collect();
    expect(rechecks).toBe(1);
    const decisions=()=>f.db.query("SELECT decision->>'$.effects[0].action.kind' FROM lifecycle_engine_events WHERE target LIKE 'transfer-layout:%' ORDER BY id").values();
    const waiting=decisions();
    await f.collect();
    expect(decisions()).toEqual(waiting);
    checking=false;
    verified=true;
    await f.collect();
    expect(started).toBe(true);
    expect(f.counts().removals).toBe(0);
    expect(await fs.readFile(file)).toEqual(f.bytes);
    expect(decisions().flat().filter(Boolean)).toEqual(["repair-view","recheck-transfer","observe-transfer","resume-transfer"]);
    const settled=decisions();
    await f.collect();
    expect(decisions()).toEqual(settled);
  } finally {await f.close();}
});

test("a lost recheck reply resumes the same repair without another client check", async()=>{
  const f=await fixture();
  try {
    const file=path.join(f.root,"downloads",f.location.relativePath,"episode.mkv");
    const digest="d".repeat(64);
    f.repo.crossSeed.bindRegistrationDigest(f.command.operationId,digest);
    const base=await f.client.inspect(f.ref);
    let checks=0,starts=0,verified=false;
    f.client.inspect=async()=>({...base,registrationDigest:digest,downloadedEver:0,integrityError:null,
      state:starts?"seeding":checks && !verified?"checking":"inactive",complete:verified,
      verifiedBytes:verified?f.bytes.length:0,uncheckedBytes:0,errorKind:null});
    f.client.recheck=async(ref,guard)=>{
      guard!(await f.client.inspect(ref));
      checks++;
      throw Error("Lost client reply");
    };
    f.client.resumeSeedOnly=async(ref,guard)=>{
      guard!(await f.client.inspect(ref));
      starts++;
    };
    await fs.unlink(file);
    await f.collect();
    expect(checks).toBe(1);
    expect(starts).toBe(0);
    await f.restart();
    await f.collect();
    expect(starts).toBe(0);
    verified=true;
    await f.collect();
    expect(checks).toBe(1);
    expect(starts).toBe(1);
    expect(await fs.readlink(file)).toBe(f.source);
    expect(f.counts().removals).toBe(0);
  } finally { await f.close(); }
});

test("a layout receipt cannot restore a link after its file binding disappears",async()=>{
  const f=await fixture();
  try {
    const file=path.join(f.root,"downloads",f.location.relativePath,"episode.mkv");
    const digest="e".repeat(64);
    f.repo.crossSeed.bindRegistrationDigest(f.command.operationId,digest);
    const base=await f.client.inspect(f.ref);
    f.client.inspect=async()=>({...base,registrationDigest:digest,downloadedEver:0,integrityError:null});
    f.client.resumeSeedOnly=async()=>{throw Error("Unexpected start");};
    await fs.unlink(file);
    f.db.run("DELETE FROM lifecycle_seed_files WHERE operation_id=?",[f.command.operationId]);
    await f.restart();
    await f.collect();
    expect(await fs.lstat(file).catch(()=>null)).toBeNull();
    expect(f.counts()).toEqual({stops:0,removals:0});
    expect(await fs.readFile(f.source)).toEqual(f.bytes);
  } finally {await f.close();}
});

test("a lost seed link cannot authorize repair over a foreign file or changed registration", async () => {
  const f=await fixture();
  try {
    const file=path.join(f.root,"downloads",f.location.relativePath,"episode.mkv");
    f.repo.crossSeed.bindRegistrationDigest(f.command.operationId,"c".repeat(64));
    await fs.unlink(file);
    await f.collect();
    expect(await fs.lstat(file).catch(()=>null)).toBeNull();
    await fs.writeFile(file,"unmanaged");
    await f.collect();
    expect(await fs.readFile(file,"utf8")).toBe("unmanaged");
    expect(f.counts()).toEqual({stops:0,removals:0});
  } finally {await f.close();}
});

test("tracker errors never blacklist or remove optimistic candidates", async () => {
  const f = await fixture();
  try {
    f.tracker(); await f.collect();
    expect(f.counts()).toEqual({ stops: 0, removals: 0 });
    expect(f.repo.crossSeed.isIncompatible(f.ref.nativeId, f.plan.id)).toBe(false);
  } finally { await f.close(); }
});

test.each(["verified", "clone"] as const)("monitor reconciles replayed %s layouts without source payload reads", async mode => {
  const f = await fixture(mode);
  const open = fs.open.bind(fs), guarded = spyOn(fs, "open").mockImplementation(async (...args) => {
    const handle = await open(...args);
    if (args[0] !== f.source) return handle;
    return new Proxy(handle, { get(target, key) {
      if (key === "read" || key === "readFile") return () => { throw new Error("Source payload reads forbidden"); };
      const value = Reflect.get(target, key, target); return typeof value === "function" ? value.bind(target) : value;
    } });
  });
  try {
    await f.collect();
    expect(f.counts()).toEqual({ stops: 1, removals: 1 });
    expect(f.repo.crossSeed.optimisticRegistration(f.command.operationId)!.status).toBe("removed");
  } finally { guarded.mockRestore(); await f.close(); }
});

test("monitor refuses a replaced legacy clone even when its length is unchanged", async () => {
  const f = await fixture("clone");
  try {
    const output = path.join(f.root, "downloads", f.location.relativePath, "episode.mkv");
    await fs.rename(output, output + ".old"); await fs.writeFile(output, f.bytes);
    await f.collect();
    expect(f.counts()).toEqual({ stops: 0, removals: 0 });
    expect(f.repo.crossSeed.isIncompatible(f.ref.nativeId, f.plan.id)).toBe(false);
  } finally { await f.close(); }
});

test("cross-seed mutations use the execution repository beforeWrite guard", async () => {
  const f = await fixture();
  try {
    const fenced = storesForJobs(f.repo.db, f.repo.jobs.guarded(() => { throw new Error("Execution no longer owns writes"); }));
    expect(() => fenced.crossSeed.markIncompatible(f.ref.nativeId, f.plan.id, "Mismatch",f.command.operationId)).toThrow("Execution no longer owns writes");
    expect(() => fenced.crossSeed.recordOptimistic(f.command.operationId,
      { planId: f.plan.id, plan: f.plan, ref: f.ref, location: f.location })).toThrow("Execution no longer owns writes");
    expect(() => fenced.crossSeed.completeOptimisticRemoval(f.command.operationId)).toThrow("Execution no longer owns writes");
    expect(f.repo.crossSeed.isIncompatible(f.ref.nativeId, f.plan.id)).toBe(false);
  } finally { await f.close(); }
});

test("a seed-only record that loses protection while stopping is retained for reconciliation", async () => {
  const f = await fixture();
  try {
    const inspect = f.client.inspect.bind(f.client);
    f.client.inspect = async ref => ({ ...await inspect(ref), seedOnly: f.counts().stops === 0 });
    await f.collect();
    expect(f.counts()).toEqual({ stops: 1, removals: 0 });
    expect(f.repo.crossSeed.optimisticRegistration(f.command.operationId)?.status).toBe("removing");
    expect(await fs.readFile(f.source)).toEqual(f.bytes);
  } finally { await f.close(); }
});

test("restart reconciles a lost remove acknowledgement without another removal", async () => {
  const f = await fixture();
  try {
    f.loseAck(); await f.collect();
    expect(f.repo.crossSeed.optimisticRegistration(f.command.operationId)!.status).toBe("removing");
    await f.restart(); await f.collect();
    expect(f.counts().removals).toBe(1);
    expect(f.repo.crossSeed.optimisticRegistration(f.command.operationId)!.status).toBe("removed");
    expect(f.repo.crossSeed.isIncompatible(f.ref.nativeId, f.plan.id)).toBe(true);
    expect(await fs.readFile(f.source)).toEqual(f.bytes);
  } finally { await f.close(); }
});

test.each(["foreign-owner", "changed-source", "primary-binding", "active-job"])("monitor refuses unsafe control: %s", async failure => {
  const f = await fixture();
  try {
    if (failure === "foreign-owner") {
      const operationId = randomUUID();
      const prior = f.repo.crossSeed.receipt(f.command.operationId)!;
      const command = {...f.command,operationId};
      expect(() => f.repo.crossSeed.saveReceipt({...prior,command})).toThrow("Seed selection changed");
      f.repo.crossSeed.saveReceipt({...prior,command,commandHash:crossSeedCommandHash(command)});
      f.repo.crossSeed.bind(f.ref,operationId);
    }
    if (failure === "changed-source") await fs.chmod(f.source, 0o644);
    if (failure === "active-job") f.inFlight();
    if (failure === "primary-binding") {
      const acquisition = queueMovieAcquisition(forMovieAdmission(f.repo), f.command.scope.targetId, "initial").acquisition;
      f.db.query("INSERT INTO lifecycle_acquisition_transfers(acquisition_id,transfer_id) VALUES('movie:' || ?,'torrent:' || ?)").run(acquisition.id, f.record.id);
    }
    await f.collect(); expect(f.counts()).toEqual({ stops: 0, removals: 0 });
    expect(f.repo.crossSeed.isIncompatible(f.ref.nativeId, f.plan.id)).toBe(false);
  } finally { await f.close(); }
});
