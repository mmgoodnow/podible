import { registrationRetirement } from "../../src/db/lifecycle/registration-sweep";
import {
  forMovieAdmission, forSettingsRead, forStateRead, forStateWrite, forTorrentRetirement,
} from "../fixtures/inputs";
import { rpcContext } from "../fixtures/rpc";
import { queueMovieAcquisition } from "../../src/movies/service";
import { claimMaintenance } from "../fixtures/pressure";
import { LostLease } from "../../src/runtime/lease";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { retirementFixture, retirementFixtureClient, retirementFixtureHash, retirementFixtureSecret } from "../fixtures/torrent-retirement";
import { TorrentRetirement } from "../../src/media/torrent-retirement";
import { allTrackerRetirementEvidence, qualifiedRetirementEvidence, readRetirementEvidence, recordRetirementEvidence, retirementDigest } from "../../src/media/torrent-retirement-evidence";
import { daemonRemovalProof, privateRetirementDaemon } from "../../src/media/torrent-retirement-transmission";
import { testWorker } from "../fixtures/native-worker";
import { torrentRetirementRouter } from "../../src/rpc/torrent-retirement-router";
import { readConsumerCount } from "../../src/media/torrent-retirement-query";
import { stewardshipBinding } from "../../src/media/torrent-stewardship";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { assertTorrentDatabaseWritable, TorrentRecordsRepo } from "../../src/db/torrent-records";
import { InventoryStore, LifecycleStore } from "@podible/lifecycle/store";
import { testStores, type TestStores } from "../fixtures/stores";

function recoveryTurn(repo: TestStores) {
  const { id } = repo.jobs.schedule({ type: "torrent_stewardship_collect", maxAttempts: 1 });
  const { active, key } = claimMaintenance(repo, id)();
  return { ctx: { active, key }, job: { id } };
}

test("an item removal and a producer cannot both own a client registration across restart", async () => {
  const release = {id:"r",provider:"fixture",externalId:"r"};
  const s = await retirementFixture({ converted: true, offerKey: release.id });
  try {
    const original = s.repo.bookTorrents.get(s.ref.infoHash)!;
    const lifecycle = new LifecycleStore(s.db,() => "2000-01-01T00:00:00.000Z");
    lifecycle.request({ id:"request",userId:1,workId:"album",family:"fixture",items:[{id:"a",format:"part",policyKey:"default"}] });
    lifecycle.begin({id:"attempt",reason:"initial",itemIds:["a"]});
    const transfer = {id:"torrent:1",clientId:s.ref.clientId,nativeId:s.ref.infoHash};
    expect(() => lifecycle.attach({acquisitionId:"attempt",transfer,release:{...release,id:"other"}}))
      .toThrow("Transfer identity conflict");
    lifecycle.attach({acquisitionId:"attempt",transfer,release});
    lifecycle.stage({acquisitionId:"attempt",transferId:transfer.id,releaseId:release.id,versionId:"v",
      items:[{itemId:"a",files:[{id:"file",path:"sample",sizeBytes:1}]}]});
    lifecycle.activate("v",["a"]);
    lifecycle.withdraw("request",1);
    const store = registrationRetirement(s.db);
    const authorize = () => ({registration:"a".repeat(64),trackers:"b".repeat(64),seedSeconds:30*86400,announcedAt:[100]});
    const daemonIdentityDigest = retirementDigest(retirementFixtureSecret);
    // The fixture's former book still owns this registration, even though
    // the album is now the only consumer and no producer is active.
    expect(store.removal("album",transfer,"op").plan(authorize(),daemonIdentityDigest)).toBeNull();
    s.repo.jobs.transaction(() => new InventoryStore(s.db).claimCustody(transfer.id,"album","book:" + original.book_id));
    const token = s.repo.jobs.transaction(() => s.repo.registrations.admit(s.ref,randomUUID()));
    expect(store.removal("album",transfer,"op").plan(authorize(),daemonIdentityDigest)).toBeNull();
    s.repo.jobs.transaction(() => s.repo.registrations.release(s.ref,token));
    const turn = store.removal("album",transfer,"op");
    const planned = turn.plan(authorize(),daemonIdentityDigest);
    expect(planned?.phase).toBe("planned");
    turn.advance(planned!,"dispatching","send",authorize());
    using reopened = openDatabase(s.db.filename);
    const repo = testStores(reopened);
    expect(() => repo.registrations.assertNoPendingRetirements()).toThrow("unresolved");
    expect(() => repo.jobs.transaction(() => repo.registrations.admit(s.ref,randomUUID()))).toThrow("retiring");
    expect(() => assertTorrentDatabaseWritable(reopened,s.ref)).toThrow("retiring");
    const resumed = registrationRetirement(reopened).removal("album",transfer,"op");
    expect(resumed.prior?.daemonIdentityDigest).toBe(daemonIdentityDigest);
    resumed.advance(resumed.prior!,"retired","absent");
    expect(() => s.repo.registrations.assertNoPendingRetirements()).not.toThrow();
    expect(() => s.repo.jobs.transaction(() => s.repo.registrations.admit(s.ref,randomUUID()))).toThrow("retired");
  } finally { await s.close(); }
});

test("uncertain maintenance dispatch fences lifecycle attachment on another connection and after reconciliation", async () => {
  const s = await retirementFixture();
  try {
    const locator = {...s.locator,operationId:randomUUID()};
    s.loseAck();
    expect((await s.service.execute(s.ctx,s.job,locator)).status).toBe("pending");
    expect(s.db.query(`SELECT json_extract(value_json,'$.claim.operationId') AS operationId
      FROM lifecycle_admissions WHERE key=?`).get(retirementDigest([s.ref.clientId,s.ref.infoHash])))
      .toEqual({operationId:locator.operationId});
    using reopened = openDatabase(s.db.filename);
    expect(new TorrentRetirement(forTorrentRetirement(testStores(reopened))).pending().map(p => p.operationId)).toEqual([locator.operationId]);
    const bind = reopened.transaction(() => new InventoryStore(reopened).attach("other","torrent:1","now"));
    expect(() => bind()).toThrow("retiring");
    expect((await s.service.execute(s.ctx,s.job,locator)).status).toBe("retired");
    expect(() => bind()).toThrow("retired");
    expect(s.removeCount()).toBe(1);
  } finally { await s.close(); }
});

test.each(["bindingDigest","configurationDigest","consumerRevision"])(
  "maintenance rejects an inconsistent %s before recovering a lost reply", async field => {
    const s = await retirementFixture({ converted: true });
    try {
      const locator = {...s.locator,operationId:randomUUID()};
      s.loseAck();
      expect((await s.service.execute(s.ctx,s.job,locator)).status).toBe("pending");
      expect(s.db.run(`UPDATE lifecycle_admissions SET value_json=json_set(value_json,?,?)
        WHERE key=?`,["$.claim."+field,"f".repeat(64),retirementDigest([s.ref.clientId,s.ref.infoHash])]).changes).toBe(1);
      using copy = openDatabase(s.db.filename);
      const service = new TorrentRetirement(forTorrentRetirement(testStores(copy)));
      expect(() => service.pending()).toThrow(/retirement/i);
      const reads = s.readCount();
      await expect(s.service.execute(s.ctx,s.job,locator)).rejects.toThrow(/retirement/i);
      expect(s.readCount()).toBe(reads);
      expect(s.removeCount()).toBe(1);
      expect(() => assertTorrentDatabaseWritable(s.db,s.ref)).toThrow("retiring");
    } finally { await s.close(); }
  });

test.each(["pending","retired"] as const)("SQLite rejects a second owner of a %s binding across restart", async status => {
  const s = await retirementFixture({ converted: true });
  try {
    if (status === "pending") s.loseAck();
    const operationId = randomUUID();
    expect((await s.service.execute(s.ctx,s.job,{...s.locator,operationId})).status).toBe(status);
    using reopened = openDatabase(s.db.filename);
    const other = randomUUID();
    expect(() => reopened.run(`INSERT INTO lifecycle_removals(key,value_json)
      SELECT ?,json_set(value_json,'$.operationId',?) FROM lifecycle_removals WHERE key=?`,
      [other,other,operationId])).toThrow(/UNIQUE constraint failed/i);
    const repo = testStores(reopened);
    expect(repo.registrations.bindingOperation(s.binding.key)).toBe(operationId);
    const service = new TorrentRetirement(forTorrentRetirement(repo),s.adapters);
    expect(service.preview().items[0]).toMatchObject({eligible:false,disposition:status === "pending" ? "pending" : "complete"});
    expect(service.pending().map(p => p.operationId)).toEqual(status === "pending" ? [operationId] : []);
    expect(await service.execute(s.rebind(repo),s.job,{...s.locator,operationId})).toMatchObject({status:"retired"});
    expect(service.pending()).toEqual([]);
    expect(service.preview().items[0]).toMatchObject({eligible:false,disposition:"complete"});
    expect(repo.registrations.review(s.ref).status).toBe("retired");
    expect(repo.registrations.bindingOperation(s.binding.key)).toBe(operationId);
    expect(s.removeCount()).toBe(1);
  } finally { await s.close(); }
});

test("lost acknowledgement reconciliation ignores stale app_state binding ownership", async () => {
  const s = await retirementFixture({ converted: true });
  try {
    const operationId = randomUUID(), other = randomUUID();
    s.loseAck();
    expect((await s.service.execute(s.ctx,s.job,{...s.locator,operationId})).status).toBe("pending");
    const key = "torrent-retirement:binding:v1:" + s.binding.key;
    s.repo.settings.setJsonState(key,other);
    expect(s.repo.registrations.bindingOperation(s.binding.key)).toBe(operationId);
    expect((await s.service.execute(s.ctx,s.job,{...s.locator,operationId})).status).toBe("retired");
    expect(s.repo.settings.getJsonState<string>(key)).toBe(other);
    expect(s.service.pending()).toEqual([]);
    expect(s.removeCount()).toBe(1);
  } finally { await s.close(); }
});

test("newer seed evidence after dispatch commitment blocks a regressed daemon counter", async () => {
  const s = await retirementFixture();
  try {
    const service = new TorrentRetirement(forTorrentRetirement(s.repo), { ...s.adapters, afterCheckpoint: async stage => {
      if (stage !== "dispatch-committed") return;
      const row = s.record()!;
      recordRetirementEvidence(forStateWrite(s.repo), { bindingKey: s.binding.key, bindingDigest: s.binding.bindingDigest,
        observedAt: new Date(s.now() + 1000).toISOString(), ownershipVerified: true, complete: true,
        actualSeedSeconds: row.secondsSeeding + 1, trackerStats: row.trackerStats });
    } });
    const result = await service.execute(s.ctx,s.job,{...s.locator,operationId:randomUUID()});
    expect(result.status).toBe("aborted");
    expect(s.removeCount()).toBe(0);
  } finally { await s.close(); }
});

test("a contradictory pending source vetoes a maintenance nomination, including inside dispatch", async () => {
  const s = await retirementFixture({ converted: true });
  try {
    expect(s.service.preview().items[0]?.eligible).toBe(true);
    s.setReadHook(() => {
      s.setReadHook(undefined);
      s.db.run("INSERT INTO lifecycle_versions(id,created_at) VALUES('unverified','now')");
      expect(s.db.run(`INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id,expected_transfer)
        SELECT 'unverified',client_id,'other',id FROM lifecycle_transfers WHERE client_id=? AND native_id=?`,
        [s.ref.clientId,s.ref.infoHash]).changes).toBe(1);
    });
    await expect(s.service.execute(s.ctx,s.job,{...s.locator,operationId:randomUUID()}))
      .rejects.toThrow("consumer inventory is incomplete");
    expect(s.service.pending()).toEqual([]);
    expect(s.service.preview().items[0]?.eligible).toBe(false);
    expect(s.removeCount()).toBe(0);
  } finally { await s.close(); }
});

test("a transfer consumer with no matching catalog key prevents retirement and reassignment", async () => {
  const s = await retirementFixture();
  try {
    expect(readConsumerCount(s.db,s.binding)).toMatchObject({complete:true,count:0});
    const previous = s.repo.bookTorrents.get(s.binding.hash)!;
    const next = s.repo.catalog.createBook({ title: "Replacement", author: "Fixture" });
    s.db.exec("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('book:900','initial','open','now')");
    s.db.run(`INSERT INTO lifecycle_acquisition_transfers SELECT 'book:900',id
      FROM lifecycle_transfers WHERE client_id=? AND native_id=?`,[s.binding.clientId,s.binding.hash]);
    expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(readConsumerCount(s.db,s.binding).complete).toBe(false);
    expect(s.service.preview().items[0]?.eligible).toBe(false);
    expect(() => s.repo.bookTorrents.reclaimOrphan(previous, next.id)).toThrow("unknown consumer");
    s.db.run("DELETE FROM lifecycle_acquisition_transfers WHERE acquisition_id='book:900'");
    expect(s.repo.bookTorrents.get(s.binding.hash)).toEqual(previous);
    expect(s.removeCount()).toBe(0);
  } finally { await s.close(); }
});

test("default orphan fence retires only the daemon record, with durable intent before I/O and a non-expiring re-add tombstone", async () => {
  const s = await retirementFixture();
  try {
    expect(s.service.preview()).toMatchObject({ automaticConfigured: true, items: [{ evidenceQualified: true, eligible: true }] });
    const operationId = randomUUID();
    expect(await s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).toMatchObject({ status: "retired", intent: { recordOnly: true, filesDeleted: false } });
    expect(s.removeCount()).toBe(1); expect(await fs.readFile(s.retainedFile, "utf8")).toBe("seed data must survive");
    expect(s.repo.bookTorrents.get(retirementFixtureHash)).not.toBeNull();
    expect(readRetirementEvidence(forStateRead(s.repo), s.binding.key)?.samples).toHaveLength(3);
    expect(() => s.repo.jobs.transaction(() => s.repo.registrations.admit(s.ref,randomUUID()))).toThrow("retired");
    expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).toThrow("retired");
    expect(() => s.repo.registrations.assertNoPendingRetirements()).not.toThrow();
    const reads = s.readCount();
    expect(await s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).toMatchObject({ status: "retired" });
    expect(s.readCount()).toBe(reads); expect(s.removeCount()).toBe(1);
    const persisted = JSON.stringify(s.db.query(`SELECT key,value_json FROM app_state
      UNION ALL SELECT key,value_json FROM lifecycle_admissions
      UNION ALL SELECT key,value_json FROM lifecycle_removals`).all());
    expect(persisted).not.toContain(retirementFixtureSecret); expect(persisted).not.toContain("tracker0.invalid");
  } finally { await s.close(); }
});

test("all current trackers including backups must supply three individually advanced spaced announcements", async () => {
  const s = await retirementFixture();
  try {
    const raw = structuredClone(s.record()!.trackerStats) as Record<string, any>[];
    raw[1]!.hasAnnounced = false;
    expect(allTrackerRetirementEvidence(raw, s.now())).toBeNull();
    raw[1]!.hasAnnounced = true; raw[1]!.lastAnnounceSucceeded = true;
    expect(allTrackerRetirementEvidence(raw, s.now())).toBeNull();
    const base = structuredClone(s.record()!.trackerStats) as Record<string, any>[];
    // A cached far-ahead backup must not let changes in the minimum timestamp forge three tracker events.
    const start = s.now(), bindingKey = retirementDigest("independent vector fixture");
    base[0]!.lastAnnounceTime = Math.floor(start / 1000) - 3600;
    let evidence;
    for (let index = 0; index < 3; index++) {
      if (index) base[0]!.lastAnnounceTime += 900;
      evidence = recordRetirementEvidence(forStateWrite(s.repo), { bindingKey, bindingDigest: s.binding.bindingDigest, observedAt: new Date(start).toISOString(),
        ownershipVerified: true, complete: true, actualSeedSeconds: 3_000_000, trackerStats: base });
    }
    expect(evidence!.samples).toHaveLength(1);
    expect(qualifiedRetirementEvidence(evidence!, s.binding.bindingDigest, s.now())).toBe(false);
  } finally { await s.close(); }
});

test("record-only evidence still rejects unknown counters and resets proof on seed-counter regression", async () => {
  const s = await retirementFixture({ frozenSeedSeconds: 60 });
  try {
    const proof = readRetirementEvidence(forStateRead(s.repo), s.binding.key)!;
    const regressed = structuredClone(proof);
    regressed.samples[0]!.actualSeedSeconds = 0;
    regressed.samples[1]!.actualSeedSeconds = 50;
    regressed.samples[2]!.actualSeedSeconds = 40;
    expect(qualifiedRetirementEvidence(regressed, s.binding.bindingDigest, s.now())).toBe(false);
    const input = { bindingKey: s.binding.key, bindingDigest: s.binding.bindingDigest,
      observedAt: new Date(s.now()).toISOString(), ownershipVerified: true, complete: true, trackerStats: s.record()!.trackerStats };
    const reset = recordRetirementEvidence(forStateWrite(s.repo), { ...input, actualSeedSeconds: 59 });
    expect(reset.samples).toHaveLength(1);
    expect(qualifiedRetirementEvidence(reset, s.binding.bindingDigest, s.now())).toBe(false);
    const unknown = recordRetirementEvidence(forStateWrite(s.repo), { ...input, actualSeedSeconds: null });
    expect(unknown.samples).toHaveLength(0);
    expect(qualifiedRetirementEvidence(unknown, s.binding.bindingDigest, s.now())).toBe(false);
  } finally { await s.close(); }
});

test("orphan checks reject attached books, admitted async producers, source-file references and missing global execution", async () => {
  const s = await retirementFixture();
  try {
    s.activeLocks.clear();
    await expect(s.service.execute(s.ctx, s.job, { ...s.locator, operationId: randomUUID() })).rejects.toThrow("global maintenance");
    expect(s.readCount()).toBe(0);
    expect(s.service.pending()).toEqual([]);
    s.activeLocks.add("*");
    const ref = { clientId: retirementFixtureClient, infoHash: retirementFixtureHash };
    const token = s.repo.jobs.transaction(() => s.repo.registrations.admit(ref,randomUUID()));
    expect(s.service.preview().items[0]!.eligible).toBe(false);
    await expect(s.service.execute(s.ctx, s.job, { ...s.locator, operationId: randomUUID() })).rejects.toThrow("consumer inventory");
    s.repo.jobs.transaction(() => s.repo.registrations.release(ref,token));
    expect(s.service.preview().items[0]!.eligible).toBe(true);
    const book = s.repo.catalog.createBook({ title: "Current owner", author: "Fixture" });
    s.db.query("UPDATE lifecycle_transfer_custody SET work_id='book:'||? WHERE work_id GLOB 'book:*'").run(book.id);
    expect(s.service.preview().items[0]!.eligible).toBe(false);
    expect(s.removeCount()).toBe(0);
  } finally { await s.close(); }
});

test("durable claim blocks producer admission and settings writes; safe pre-dispatch abort releases only the claim", async () => {
  const s = await retirementFixture();
  try {
    const operationId = randomUUID();
    const service = new TorrentRetirement(forTorrentRetirement(s.repo), { ...s.adapters, afterCheckpoint: async stage => {
      if (stage !== "intent-committed") return;
      expect(() => s.repo.jobs.transaction(() => s.repo.registrations.admit(s.ref,randomUUID()))).toThrow("retiring");
      expect(() => s.repo.settings.updateSettings(s.repo.settings.ensureSettings())).toThrow("retirement");
      throw new Error("Crash before dispatch");
    } });
    await expect(service.execute(s.ctx, s.job, { ...s.locator, operationId })).rejects.toThrow("Crash before dispatch");
    expect(service.intent(operationId)?.phase).toBe("planned"); expect(s.removeCount()).toBe(0);
    expect(() => s.repo.jobs.cancel(s.job.id)).toThrow("reconcile");
    // A prior release could still have persisted a cancelled maintenance run.
    expect(s.repo.operations.cancel(s.repo.jobs.getJobExecution(s.job.id)!.run_id)).toBe(true);
    await expect(s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).rejects.toBeInstanceOf(LostLease);
    const { ctx, job } = recoveryTurn(s.repo);
    expect(await s.service.execute(ctx, job, { ...s.locator, operationId })).toMatchObject({ status: "aborted" });
    expect(s.repo.registrations.bindingOperation(s.binding.key)).toBeNull();
    expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).not.toThrow();
    expect(s.repo.bookTorrents.get(retirementFixtureHash)).not.toBeNull();
    const retry = randomUUID();
    expect((await s.service.execute(ctx, job, { ...s.locator, operationId: retry })).status).toBe("retired");
    expect(s.repo.registrations.bindingOperation(s.binding.key)).toBe(retry);
    expect(s.removeCount()).toBe(1);
  } finally { await s.close(); }
});

test("a changed dispatch receipt blocks removal even when client counters did not change", async () => {
  const s = await retirementFixture({ converted: true });
  try {
    const operationId = randomUUID();
    const send = s.daemon.removeRecord;
    s.daemon.removeRecord = async (binding,snapshot,obligation,beforeSend) => {
      const unchanged = s.service.intent(operationId)!.removalProof!;
      expect(s.db.run(`UPDATE lifecycle_removals SET value_json=json_set(value_json,'$.removalProof.seedSeconds',99999999)
        WHERE key=?`,[operationId]).changes).toBe(1);
      return send(binding,snapshot,obligation,() => beforeSend(unchanged));
    };
    await expect(s.service.execute(s.ctx,s.job,{...s.locator,operationId})).rejects.toThrow("Retirement intent changed");
    expect(s.removeCount()).toBe(0);
    expect(s.record()).not.toBeNull();
    expect(s.service.intent(operationId)?.removalProof?.seedSeconds).toBe(99999999);
    expect(() => assertTorrentDatabaseWritable(s.db,s.ref)).toThrow("retiring");
  } finally { await s.close(); }
});

test.each(["repeated","missing","late"] as const)("record removal refuses %s authorization and retains the claim", async fault => {
  const s = await retirementFixture({ converted: true });
  try {
    const operationId = randomUUID();
    let send = () => {};
    let dispatched = 0;
    s.daemon.removeRecord = async (binding,snapshot,_,beforeSend) => {
      send = () => {
        beforeSend(daemonRemovalProof(binding,snapshot,s.now())!);
        dispatched++;
      };
      if (fault === "repeated") { send(); send(); }
      if (fault === "missing") s.setRecord(null);
    };
    const result = await s.service.execute(s.ctx,s.job,{...s.locator,operationId});
    expect(dispatched).toBe(fault === "repeated" ? 1 : 0);
    expect(result).toMatchObject({status:"pending",intent:{phase:"uncertain"}});
    if (fault === "late") expect(send).toThrow();
    expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).toThrow("retiring");
    expect(await fs.readFile(s.retainedFile, "utf8")).toBe("seed data must survive");
  } finally { await s.close(); }
});

test("lost removal acknowledgement reconciles exact absence after reopening the service without another remove", async () => {
  const s = await retirementFixture();
  try {
    const operationId = randomUUID(); s.loseAck();
    expect(await s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).toMatchObject({ status: "pending", intent: { phase: "uncertain" } });
    expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).toThrow("retiring");
    s.identities.sessionDigest = retirementDigest("restarted after removal");
    using db = openDatabase(s.db.filename);
    const repo = testStores(db);
    const reopened = new TorrentRetirement(forTorrentRetirement(repo), s.adapters);
    // An empty replacement daemon cannot acknowledge the original removal.
    const identity = s.identities.identityDigest;
    s.identities.identityDigest = retirementDigest("different private daemon");
    await expect(reopened.execute(s.rebind(repo), s.job, { ...s.locator, operationId }))
      .rejects.toThrow("Private daemon identity/session/record changed");
    expect(() => assertTorrentDatabaseWritable(db, s.ref)).toThrow("retiring");
    expect(s.removeCount()).toBe(1);
    s.identities.identityDigest = identity;
    expect(await reopened.execute(s.rebind(repo), s.job, { ...s.locator, operationId })).toMatchObject({ status: "retired" });
    expect(s.removeCount()).toBe(1); expect(await fs.readFile(s.retainedFile, "utf8")).toBe("seed data must survive");
  } finally { await s.close(); }
});

test("a planned-only daemon restart safely aborts the claim; an uncertain dispatch stays fenced on the same session change", async () => {
  for (const phase of ["planned", "uncertain"] as const) {
    const s = await retirementFixture();
    try {
      const operationId = randomUUID();
      if (phase === "planned") {
        const preparing = new TorrentRetirement(forTorrentRetirement(s.repo), { ...s.adapters,
          afterCheckpoint: async stage => { if (stage === "intent-committed") throw new Error("Planned interruption"); } });
        await expect(preparing.execute(s.ctx, s.job, { ...s.locator, operationId })).rejects.toThrow("Planned interruption");
      } else { s.rejectBeforeEffect(); await s.service.execute(s.ctx, s.job, { ...s.locator, operationId }); }
      s.identities.sessionDigest = retirementDigest("new private daemon session");
      if (phase === "planned") {
        expect(await s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).toMatchObject({ status: "aborted" });
        expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).not.toThrow();
        const token = s.repo.jobs.transaction(() => s.repo.registrations.admit(s.ref,randomUUID()));
        s.repo.jobs.transaction(() => s.repo.registrations.release(s.ref,token));
        expect(s.removeCount()).toBe(0);
      } else {
        await expect(s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).rejects.toThrow("session/record changed");
        expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).toThrow("retiring");
        expect(s.removeCount()).toBe(1);
      }
      expect(s.record()).not.toBeNull(); expect(await fs.readFile(s.retainedFile, "utf8")).toBe("seed data must survive");
    } finally { await s.close(); }
  }
});

test("a retry cannot lose seed time earned since the last collection even for an unregistered orphan", async () => {
  const s = await retirementFixture({frozenSeedSeconds:60});
  try {
    const input = { ...s.locator, operationId:randomUUID() };
    for (const seconds of [90,120]) {
      s.record()!.secondsSeeding = seconds;
      s.rejectBeforeEffect();
      expect(await s.service.execute(s.ctx,s.job,input)).toMatchObject({status:"pending"});
    }
    s.record()!.secondsSeeding = 110;
    const restarted = new TorrentRetirement(forTorrentRetirement(s.repo),s.adapters);
    expect(await restarted.execute(s.ctx,s.job,input)).toMatchObject({status:"pending"});
    expect(s.removeCount()).toBe(2);
    s.record()!.secondsSeeding = 120;
    expect(await restarted.execute(s.ctx,s.job,input)).toMatchObject({status:"retired"});
    expect(s.removeCount()).toBe(3);
  } finally { await s.close(); }
});

test.each(["counter","announcements","tracker changed","mode changed","instance changed","directory changed","session challenge"])("final Transmission read guards the durable dispatch: %s", async fault => {
  const s = await retirementFixture({frozenSeedSeconds:60});
  try {
    const identity = { id:retirementFixtureClient.slice("transmission:".length), username:"fixture", password:"p".repeat(32) };
    let session = "s".repeat(32);
    const row = s.record()!;
    const reports = row.trackerStats as {announce:string;lastAnnounceTime:number}[];
    const collected = reports[0]!.lastAnnounceTime;
    s.setNow(s.now()+600_000);
    row.secondsSeeding = 90;
    let reads = 0, removes = 0;
    const fetcher: typeof fetch = Object.assign(async (_url:Parameters<typeof fetch>[0], init?:RequestInit) => {
      if (new Headers(init?.headers).get("x-transmission-session-id") !== session)
        return new Response(null,{status:409,headers:{"X-Transmission-Session-Id":session}});
      const method = JSON.parse(String(init?.body)).method;
      if (method === "session-get") return Response.json({result:"success",arguments:{"session-id":session}});
      if (method === "torrent-get") {
        if (++reads === 2) {
          row.secondsSeeding = 120;
          for (const tracker of reports) tracker.lastAnnounceTime = collected+180;
          if (fault === "tracker changed") reports[0]!.announce += "/different";
          if (fault === "mode changed") row.labels.push("Podible Seed Only");
          if (fault === "instance changed") row.id++;
          if (fault === "directory changed") row.downloadDir += "/moved";
        }
        return Response.json({result:"success",arguments:{torrents:[row]}});
      }
      if (method !== "torrent-remove") throw new Error("Unexpected method");
      removes++;
      if (fault === "session challenge") {
        session = "r".repeat(32);
        return new Response(null,{status:409,headers:{"X-Transmission-Session-Id":session}});
      }
      return new Response(null,{status:503});
    },{preconnect:fetch.preconnect});
    const daemon = privateRetirementDaemon({readIdentity:()=>identity,fetcher,now:s.now});
    const input = {...s.locator,operationId:randomUUID()};
    const restart = () => new TorrentRetirement(forTorrentRetirement(s.repo),{daemon,now:s.now,readIdentityDigest:()=>retirementDigest(identity)});
    const service = restart();
    const result = await service.execute(s.ctx,s.job,input);
    if (fault.endsWith("changed")) {
      expect(result.status).toBe("aborted");
      expect(removes).toBe(0);
      expect(service.pending()).toEqual([]);
      expect(() => assertTorrentDatabaseWritable(s.db,s.ref)).not.toThrow();
      return;
    }
    expect(result.status).toBe("pending");
    expect(removes).toBe(1);
    expect(service.intent(input.operationId)?.removalProof).toMatchObject({
      seedSeconds:120, announcedAt:[collected+180,collected+180],
    });
    if (fault === "session challenge") {
      using db = openDatabase(s.db.filename);
      const repo = testStores(db);
      const reopened = new TorrentRetirement(forTorrentRetirement(repo),{
        daemon:privateRetirementDaemon({readIdentity:()=>identity,fetcher,now:s.now}),
        now:s.now,readIdentityDigest:()=>retirementDigest(identity),
      });
      await expect(reopened.execute(s.rebind(repo),s.job,input)).rejects.toThrow("Private daemon identity/session/record changed");
      expect(removes).toBe(1);
      expect(() => assertTorrentDatabaseWritable(db,s.ref)).toThrow("retiring");
      expect(await fs.readFile(s.retainedFile,"utf8")).toBe("seed data must survive");
      return;
    }
    if (fault === "counter") row.secondsSeeding = 110;
    else reports[1]!.lastAnnounceTime -= 60;
    expect(await restart().execute(s.ctx,s.job,input)).toMatchObject({status:"pending"});
    expect(removes).toBe(1);
    expect(() => assertTorrentDatabaseWritable(s.db,s.ref)).toThrow("retiring");
  } finally { await s.close(); }
});

test("unknown pre-effect acknowledgement retains admission closure and safely retries only the same fenced record", async () => {
  const s = await retirementFixture();
  try {
    const operationId = randomUUID(); s.rejectBeforeEffect();
    expect(await s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).toMatchObject({ status: "pending" });
    expect(s.record()).not.toBeNull(); expect(() => s.repo.registrations.assertNoPendingRetirements()).toThrow();
    expect(await s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).toMatchObject({ status: "retired" });
    expect(s.removeCount()).toBe(2);
  } finally { await s.close(); }
});

test("crash/cancellation after dispatch intent never opens admission or resends under a cancelled origin", async () => {
  const s = await retirementFixture();
  try {
    const operationId = randomUUID();
    const crashing = new TorrentRetirement(forTorrentRetirement(s.repo), { ...s.adapters, afterCheckpoint: async stage => { if (stage === "dispatch-committed") throw new Error("Crash before RPC"); } });
    await expect(crashing.execute(s.ctx, s.job, { ...s.locator, operationId })).rejects.toThrow("Crash before RPC");
    expect(s.removeCount()).toBe(0); expect(crashing.intent(operationId)?.phase).toBe("dispatching");
    expect(() => s.repo.jobs.cancel(s.job.id)).toThrow("reconcile");
    // A prior release could still have persisted a cancelled maintenance run.
    expect(s.repo.operations.cancel(s.repo.jobs.getJobExecution(s.job.id)!.run_id)).toBe(true);
    await expect(s.service.execute(s.ctx, s.job, { ...s.locator, operationId })).rejects.toBeInstanceOf(LostLease);
    const { ctx, job } = recoveryTurn(s.repo);
    expect(await s.service.execute(ctx, job, { ...s.locator, operationId })).toMatchObject({ status: "pending" });
    expect(s.removeCount()).toBe(0); expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).toThrow("retiring");
    s.setRecord(null); // A previously issued command may still complete after cancellation.
    expect(await s.service.execute(ctx, job, { ...s.locator, operationId })).toMatchObject({ status: "retired" });
  } finally { await s.close(); }
});

test("binding, daemon session, seed-time and all-tracker evidence changes cannot authorize a broader replay", async () => {
  for (const change of ["binding", "session", "seed", "tracker"] as const) {
    const s = await retirementFixture();
    try {
      const operationId = randomUUID(); s.rejectBeforeEffect();
      await s.service.execute(s.ctx, s.job, { ...s.locator, operationId });
      if (change === "binding") expect(s.db.run(`UPDATE lifecycle_transfers SET root_token=? WHERE client_id=? AND native_id=?`,
        [randomUUID(), retirementFixtureClient, retirementFixtureHash]).changes).toBe(1);
      if (change === "session") s.identities.sessionDigest = retirementDigest("replacement daemon session");
      if (change === "seed") s.record()!.secondsSeeding = 1;
      if (change === "tracker") (s.record()!.trackerStats as Record<string, any>[])[1]!.lastAnnounceSucceeded = true;
      try { await s.service.execute(s.ctx, s.job, { ...s.locator, operationId }); } catch { /* Changed evidence may be surfaced as a failed durable gate. */ }
      expect(s.removeCount()).toBe(1); expect(s.record()).not.toBeNull();
      expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).toThrow("retiring");
    } finally { await s.close(); }
  }
});

test("intent persistence failure rolls back the claim and never performs removal under a SQLite writer", async () => {
  const s = await retirementFixture();
  try {
    s.db.exec(`CREATE TRIGGER reject_retirement_intent BEFORE INSERT ON lifecycle_removals
      BEGIN SELECT RAISE(ABORT,'intent persistence rejected'); END`);
    await expect(s.service.execute(s.ctx, s.job, { ...s.locator, operationId: randomUUID() })).rejects.toThrow("intent persistence rejected");
    expect(s.removeCount()).toBe(0); expect(s.service.pending()).toEqual([]);
    expect(() => s.repo.registrations.assertNoPendingRetirements()).not.toThrow();
    expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).not.toThrow();
  } finally { await s.close(); }
});

test.each([[undefined, "unregistered"], [0, "unregistered"], [0, "live"], [0, "timeout"]] as const)(
  "real default dispatcher/Reflow retirement hook respects frozen seed=%s and backup=%s inside its own global step", async (frozenSeedSeconds, backup) => {
  const s = await retirementFixture({ frozenSeedSeconds });
  let runtime: Awaited<ReturnType<typeof testWorker>> | undefined;
  try {
    if (frozenSeedSeconds === 0) {
      const evidence = readRetirementEvidence(forStateRead(s.repo), s.binding.key)!;
      expect(evidence.samples.map(sample => sample.actualSeedSeconds)).toEqual([0, 0, 0]);
      expect(qualifiedRetirementEvidence(evidence, s.binding.bindingDigest, s.now())).toBe(true);
      expect(s.service.preview().items[0]!.eligible).toBe(true);
    }
    const tracker = (s.record()!.trackerStats as Record<string, any>[])[1]!;
    if (backup === "live") { tracker.lastAnnounceSucceeded = true; tracker.lastAnnounceResult = "Success"; }
    if (backup === "timeout") tracker.lastAnnounceTimedOut = true;
    const ctx: Parameters<typeof testWorker>[0] = { db: s.repo.db, getSettings: () => s.repo.settings.ensureSettings(), onLog() {},
      stewardshipAdapters: { connection: s.connection, now: s.now, retirement: s.adapters } };
    runtime = await testWorker(ctx);
    const deadline = Date.now() + 7000;
    while (s.repo.jobs.getJob(s.job.id)?.status !== "succeeded") {
      await runtime.reconcile();
      if (Date.now() > deadline) throw new Error(`Default retirement hook did not complete: ${s.repo.jobs.getJob(s.job.id)?.error}`);
      await Bun.sleep(15);
    }
    const eligible = backup === "unregistered";
    expect(s.removeCount()).toBe(eligible ? 1 : 0);
    if (eligible) expect(s.record()).toBeNull();
    else {
      expect(s.record()!.secondsSeeding).toBe(0);
      expect(s.service.preview().items[0]!.eligible).toBe(false);
      expect(() => assertTorrentDatabaseWritable(s.db, s.ref)).not.toThrow();
    }
    expect(ctx.activeLocks!.has("*")).toBe(false);
    expect(await fs.readFile(s.retainedFile, "utf8")).toBe("seed data must survive");
  } finally { await runtime?.stop(); await s.close(); }
}, 15_000);

test("admin retirement inspection is read-only and does not expose a direct HTTP removal mutation", async () => {
  const s = await retirementFixture();
  try {
    const router = torrentRetirementRouter;
    expect(Object.keys(router.routes)).toEqual(["preview", "get"]);
    const context = (token?: string) => rpcContext(s.repo, token, { startTime: 0, providers: { "torrent-retirement": s.adapters } });
    await expect(context().execute(router.routes.preview, {})).rejects.toMatchObject({ code: -32001 });
    expect(s.readCount()).toBe(0); expect(s.removeCount()).toBe(0);
    const snapshot = () => ({
      settings: s.db.query("SELECT * FROM app_state ORDER BY key").all(),
      admissions: s.db.query("SELECT * FROM lifecycle_admissions ORDER BY key").all(),
      removals: s.db.query("SELECT * FROM lifecycle_removals ORDER BY key").all(),
    });
    const before = snapshot();
    const admin = s.repo.identity.upsertUser({ provider: "local", providerUserId: "retirement-admin", username: "admin", isAdmin: true });
    s.repo.identity.createSession(admin.id, hashSessionToken("retirement-admin"), null, "browser");
    // No injected fence or held maintenance lane: production dispatch must install its own read-only fence.
    expect(await context("retirement-admin").execute(router.routes.preview, {})).toMatchObject({
      automaticConfigured: true, items: [{ evidenceQualified: true, eligible: true }],
    });
    expect(snapshot()).toEqual(before);
    expect(s.readCount()).toBe(0); expect(s.removeCount()).toBe(0);
  } finally { await s.close(); }
});

test("targeted orphan consumer SQL ignores more than 2000 unrelated links/assets but finds exact source and publication dependencies", async () => {
  const s = await retirementFixture();
  try {
    const settings = s.repo.settings.ensureSettings(); settings.movies.managedRoot = path.join(s.root, "movies"); s.repo.settings.updateSettings(settings);
    const owner = s.repo.catalog.createBook({ title: "Unrelated live book", author: "Fixture" });
    const stamp = new Date(s.now()).toISOString();
    const asset = s.db.query("INSERT INTO assets(book_id,kind,mime,total_size,created_at,updated_at) VALUES(?,'single','audio/mp4',1,?,?) RETURNING id")
      .get(owner.id, stamp, stamp) as { id: number };
    const fileKey = s.db.query("INSERT INTO asset_file_keys(asset_id,source_path,start,end,duration_ms,updated_at) VALUES(?,?,0,1,1,?) RETURNING inventory_id");
    const file = s.db.query("INSERT INTO lifecycle_files(id,path,size_bytes) VALUES(?,?,1)");
    const insertFile = s.db.transaction((content: string, source: string) => {
      const key = fileKey.get(asset.id, source, stamp) as { inventory_id: string };
      file.run(key.inventory_id, content);
    });
    const user = s.repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer", isAdmin: true });
    const target = s.repo.movies.request(user.id, { tmdbId: 99001, title: "Movie", originalTitle: "Movie", year: 2024,
      overview: "", originalLanguage: "en", posterUrl: null, imdbId: null }, defaultVideoQualityPolicy);
    const acquisition = queueMovieAcquisition(forMovieAdmission(s.repo), target.targetId, "initial").acquisition;
    const records = new TorrentRecordsRepo(s.db);
    const link = s.db.query("INSERT INTO lifecycle_acquisition_transfers(acquisition_id,transfer_id) VALUES(?,?)");
    s.db.transaction(() => {
      for (let index = 0; index < 2005; index++) {
        insertFile(`/unrelated/content/${index}`, `/unrelated/source/${index}`);
        const nativeId = index.toString(16).padStart(40, "0");
        const record = records.reserve({ clientId: "fixture:unrelated", nativeId },
          { rootId: "movies", relativePath: nativeId }, "fixture");
        link.run("movie:" + acquisition.id, "torrent:" + record.id);
      }
    })();
    expect(readConsumerCount(s.db, s.binding)).toMatchObject({ complete: true, count: 0, activePublications: 0 });
    expect(s.service.preview().items[0]).toMatchObject({ eligible: true });
    const hash = "f".repeat(40);
    const ref = { clientId: retirementFixtureClient, nativeId: hash }, location = { rootId: "movies", relativePath: hash };
    const row = new TorrentRecordsRepo(s.db).reserve(ref, location, "orphan", { ownership_tag: "Podible Movies" });
    const screen = stewardshipBinding(forSettingsRead(s.repo), "screen", { ...row }, retirementFixtureClient)!;
    expect(readConsumerCount(s.db, screen)).toMatchObject({ complete: true, count: 0 });
    insertFile("/unrelated/consumer", path.join(screen.directory, "wanted.mkv"));
    expect(readConsumerCount(s.db, screen).count).toBe(1);
    const id = randomUUID();
    const version = s.repo.movies.recordVersion(acquisition.id, { identityVerified: true, source: "web", cut: "theatrical",
      width: 1920, height: 1080, videoCodec: "h264", dynamicRange: "sdr", audioLanguages: ["en"], proper: false },
      [{ id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 1, probe: {} }]);
    s.repo.movies.stagePublication(target.targetId, version);
    expect(readConsumerCount(s.db, screen).activePublications).toBe(0);
    expect(s.repo.movies.bindDownload(acquisition.id, ref, location, "orphan")).toBe(row.id);
    expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(readConsumerCount(s.db, screen)).toMatchObject({ complete: true, activePublications: 1 });
    expect(readConsumerCount(s.db, screen).count).toBeGreaterThan(1);
  } finally { await s.close(); }
});

test.each(["normal", "frozen-zero", "changed-session", "replacement-record", "live-backup", "timeout-backup", "seed-regression", "unknown-seed", "incomplete"] as const)("private record-only transport pins session, identity and integrity without a minimum seed duration: %s", async mode => {
  const s = await retirementFixture({ frozenSeedSeconds: mode === "frozen-zero" ? 0 : 60 });
  try {
    let row = structuredClone(s.record()), session = "s".repeat(32), removes = 0;
    const methods: string[] = [];
    const identity = { id: retirementFixtureClient.slice("transmission:".length), username: "fixture", password: "p".repeat(32) };
    const fetcher: typeof fetch = Object.assign(async (_input: Parameters<typeof fetch>[0], init?: RequestInit) => {
      const body = JSON.parse(String(init?.body)) as { method: string; arguments: Record<string, unknown> };
      methods.push(body.method);
      if (body.method === "torrent-remove") {
        removes++;
        expect(body.arguments).toEqual({ ids: [7], "delete-local-data": false });
        if (mode === "changed-session") session = "r".repeat(32);
      }
      if (new Headers(init?.headers).get("x-transmission-session-id") !== session)
        return new Response(null, { status: 409, headers: { "X-Transmission-Session-Id": session } });
      if (body.method === "session-get") return Response.json({ result: "success", arguments: { "session-id": session } });
      if (body.method === "torrent-get") return Response.json({ result: "success", arguments: { torrents: row ? [row] : [] } });
      if (body.method === "torrent-remove") { row = null; return Response.json({ result: "success", arguments: {} }); }
      throw new Error("Forbidden daemon control");
    }, { preconnect: fetch.preconnect });
    const daemon = privateRetirementDaemon({ readIdentity: () => identity, fetcher, now: s.now });
    const snapshot = await daemon.read(s.binding);
    if (mode === "replacement-record") row!.id++;
    if (mode === "live-backup") (row!.trackerStats as Record<string, any>[])[1]!.lastAnnounceSucceeded = true;
    if (mode === "timeout-backup") (row!.trackerStats as Record<string, any>[])[1]!.lastAnnounceTimedOut = true;
    if (mode === "seed-regression") row!.secondsSeeding--;
    if (mode === "unknown-seed") delete (row as Record<string, unknown>).secondsSeeding;
    if (mode === "incomplete") row!.haveValid--;
    if (mode === "normal" || mode === "frozen-zero") {
      await expect(daemon.removeRecord(s.binding,snapshot,"minimum",() => {})).rejects.toThrow();
      expect(removes).toBe(0);
      await daemon.removeRecord(s.binding,snapshot,"confirmed-unregistered-orphan",() => {});
      expect(row).toBeNull(); expect(removes).toBe(1);
    } else {
      await expect(daemon.removeRecord(s.binding,snapshot,"confirmed-unregistered-orphan",() => {})).rejects.toThrow();
      expect(row).not.toBeNull(); expect(removes).toBe(mode === "changed-session" ? 1 : 0);
    }
    expect(methods.every(method => ["session-get", "torrent-get", "torrent-remove"].includes(method))).toBe(true);
  } finally { await s.close(); }
});
