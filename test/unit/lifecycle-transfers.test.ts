import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { openDatabase } from "../../src/db";
import { claimManagedFile } from "../../src/media/file-inventory";
import { torrentRecords } from "../../src/db/lifecycle/transfers";
import { crossSeedCommandHash, crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { testStores } from "../fixtures/stores";

const ref = { clientId: "transmission:" + randomUUID(), nativeId: "a".repeat(40) };
const location = { rootId: "movies", relativePath: "film" };
const proof = { key: "binding", bindingDigest: "digest", contextJson: "{}" };

test("transfer storage retains metadata, indexes and numeric references", () => {
  using db = openDatabase(":memory:");
  const { id } = new TorrentRecordsRepo(db).reserve(ref, location, "offer", {
    root_path:"/media",root_token:"token",ownership_tag:"Podible Movies",
  });
  testStores(db).setStewardshipBindingProof(ref.clientId,ref.nativeId,proof);
  db.run("INSERT INTO tv_acquisition_pack_evidence VALUES(?,'{}')",[id]);
  const migrated = db.query(`SELECT * FROM ${torrentRecords}`);
  const before = migrated.all();
  expect(before).toMatchObject([{id,root_path:"/media",root_token:"token",ownership_tag:"Podible Movies",
    stewardship_binding_json:JSON.stringify(proof)}]);
  expect(db.query("SELECT client_id,native_id FROM lifecycle_transfers WHERE id=?").get("torrent:" + id))
    .toEqual({ client_id: ref.clientId, native_id: ref.nativeId });
  expect(db.query("SELECT tbl_name FROM sqlite_schema WHERE name='torrent_by_offer'").get()).toEqual({ tbl_name: "lifecycle_transfers" });
  expect(db.query("SELECT name FROM pragma_index_info('torrent_by_offer')").values()).toEqual([["offer_key"]]);
  for (const name of ["tv_acquisition_rejections", "tv_acquisition_pack_evidence"]) {
    expect(db.query(`SELECT "table","to" FROM pragma_foreign_key_list(?) WHERE "from"='torrent_id'`).get(name))
      .toEqual({ table: "lifecycle_transfers", to: "registration_id" });
  }
  expect(db.query("SELECT type FROM sqlite_schema WHERE name IN ('media_torrents','torrent_keys')").all()).toEqual([]);
  expect(() => db.exec("DELETE FROM lifecycle_transfers WHERE registration_id IS NOT NULL")).toThrow(/FOREIGN KEY/);
  expect(migrated.all()).toEqual(before);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("registration IDs keep increasing after deletion with and without surviving rows", () => {
  using db = openDatabase(":memory:");
  const records = new TorrentRecordsRepo(db);
  records.reserve(ref, location, "first");
  const other = { ...ref, nativeId:"b".repeat(40) };
  const high = records.reserve(other,location,"old");
  db.run("DELETE FROM lifecycle_transfers WHERE registration_id=?",[high.id]);
  const next = records.reserve(other,location,"new");
  expect(next.id).toBe(high.id + 1);
  db.exec("DELETE FROM lifecycle_transfers");
  expect(records.reserve(ref,location,"again").id).toBeGreaterThan(next.id);
});

test("a new registration cannot claim an existing transfer without a local key", () => {
  using db = openDatabase(":memory:");
  db.run("INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('torrent:1',?,?)", [ref.clientId,ref.nativeId]);
  const records = new TorrentRecordsRepo(db);
  expect(records.byId(1)).toBeNull();
  expect(() => records.reserve(ref, location, "new")).toThrow("Transfer identity conflict");
  expect(db.query(`SELECT * FROM ${torrentRecords}`).all()).toEqual([]);
  expect(db.query("SELECT id FROM lifecycle_transfers").values()).toEqual([["torrent:1"]]);
});

test("replayed reservations register atomically and only update matching metadata", () => {
  using db = openDatabase(":memory:");
  const records = new TorrentRecordsRepo(db);
  const oldId = records.reserve(ref,location,"first").id;
  const repo = testStores(db);
  const retry = records.reserve(ref, location, "second", { ownership_tag: "Podible Movies" });
  expect(records.byId(oldId)).toEqual(retry);
  expect(retry).toMatchObject({ id: oldId, offer_key: "first", ownership_tag: "Podible Movies" });
  expect(() => records.reserve(ref, location, "third", { ownership_tag: "other" })).toThrow("ownership");
  const other = { ...ref, clientId: "transmission:" + randomUUID() };
  const next = records.reserve(other, location, "other");
  expect(next.id).not.toBe(oldId);
  const snapshot = { ref: other, location, state: "seeding" as const, complete: true, bytesDone: 4, sizeBytes: 4,
    downloadBytesPerSecond: 0, message: null, observedAt: "2026-01-01T00:00:00.000Z" };
  expect(() => records.observe(oldId, snapshot)).toThrow("another identity");
  records.observe(next.id, snapshot);
  repo.setStewardshipBindingProof(other.clientId, other.nativeId, proof);
  expect(db.query("SELECT observation_json,stewardship_binding_json FROM lifecycle_transfers WHERE registration_id IS NOT NULL ORDER BY registration_id").all()).toEqual([
    { observation_json: null, stewardship_binding_json: null },
    { observation_json: JSON.stringify(snapshot), stewardship_binding_json: JSON.stringify(proof) },
  ]);
  db.exec("INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('external','other','taken')");
  expect(() => records.reserve({ clientId: "other", nativeId: "taken" }, location, "conflict")).toThrow("identity conflict");
  expect(db.query("SELECT registration_id FROM lifecycle_transfers WHERE registration_id IS NOT NULL ORDER BY registration_id").values()).toEqual([[oldId], [next.id]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("optimistic removal respects other acquisitions and anonymous seed links independently", () => {
  using db = openDatabase(":memory:");
  db.transaction(() => claimManagedFile(db,{id:"source",relativePath:"film.mkv",sizeBytes:4,probe:{}},"now"))();
  const repo = testStores(db);
  const operationId = randomUUID(), planId = "b".repeat(64);
  const command = crossSeedCommandSchema.parse({ operationId, scope: { media: "movie", targetId: 1 }, releaseId: 1 });
  const receipt = { command, commandHash: crossSeedCommandHash(command), jobId: 1, createdAt: "now" };
  repo.crossSeed.saveReceipt(receipt);
  const { id: torrentId } = repo.reuse.reserveReuseTorrent(ref, location, "offer", command.scope, operationId);
  const transferId = "torrent:" + torrentId;
  db.run("INSERT INTO lifecycle_reuse_plans(operation_id,value_json,updated_at) VALUES(?,?,?)",
    [operationId, JSON.stringify({ operationId, planId, ref, location, torrentId, status: "monitoring",
      plan: { id:planId, candidate:{identity:{v1:ref.nativeId}}, files:[{role:"content",source:{id:"source"}}] } }), "now"]);
  const finish = (ids: string[]) => repo.crossSeed.recordOutcome(receipt,
    { kind: "seeding", reason: "reuse", at: "now", torrentId, planId, infoHash:ref.nativeId }, ids);
  const links = () => db.query("SELECT * FROM lifecycle_transfer_files").values();
  expect(() => finish(["unplanned"])).toThrow("changed its registration or files");
  db.exec(`CREATE TRIGGER abort_receipt BEFORE INSERT ON lifecycle_reuse_operations
    BEGIN SELECT RAISE(ABORT,'stop receipt'); END`);
  expect(() => finish(["source"])).toThrow("stop receipt");
  expect(links()).toEqual([]);
  db.exec("DROP TRIGGER abort_receipt");
  finish(["source","source"]);
  finish(["source"]);
  expect(() => finish(["source","late"])).toThrow("changed its registration or files");
  expect(db.query("SELECT count(*) FROM lifecycle_seed_files").values()).toEqual([[1]]);
  expect(links()).toEqual([[transferId, "managed:source"]]);
  const identity = {clientId:ref.clientId,infoHash:ref.nativeId};
  const producer = repo.jobs.transaction(() => repo.registrations.admit(identity,randomUUID()));
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
  expect(() => repo.crossSeed.markIncompatible(ref.nativeId, planId, "mismatch",operationId)).toThrow("ownership changed");
  repo.jobs.transaction(() => repo.registrations.release(identity,producer));
  db.exec("INSERT INTO lifecycle_versions(id,created_at) VALUES('unresolved','now')");
  db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id,expected_transfer) VALUES('unresolved',?,?,?)",
    [ref.clientId,ref.nativeId,transferId]);
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
  db.exec("DELETE FROM lifecycle_origin_holds");
  repo.crossSeed.markIncompatible(ref.nativeId, planId, "mismatch",operationId);
  expect(() => repo.jobs.transaction(() => repo.registrations.admit(identity,randomUUID()))).toThrow("admission is blocked");
  expect(() => finish(["source"])).toThrow("no longer belongs");
  expect(links()).toEqual([[transferId, "managed:source"]]);
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(true);
  db.exec("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('attempt','test','open','now')");
  db.query("INSERT INTO lifecycle_acquisition_transfers VALUES('attempt',?)").run(transferId);
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
  expect(() => repo.crossSeed.completeOptimisticRemoval(operationId)).toThrow("Primary torrent cannot be removed");
  expect(repo.crossSeed.registrationOwner(ref)).toBe(operationId);
  expect(repo.reuse.reuseTorrent(ref)?.id).toBe(torrentId);
  expect(links()).toEqual([[transferId, "managed:source"]]);
  db.exec("DELETE FROM lifecycle_acquisition_transfers");
  db.exec("INSERT INTO lifecycle_files VALUES('other','elsewhere',10)");
  db.query("INSERT INTO lifecycle_seed_files(transfer_id,file_id) VALUES(?,'other')").run(transferId);
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
  expect(() => repo.crossSeed.completeOptimisticRemoval(operationId)).toThrow("Primary torrent cannot be removed");
  db.exec("DELETE FROM lifecycle_seed_files WHERE file_id='other'");
  repo.crossSeed.completeOptimisticRemoval(operationId);
  expect(repo.registrations.state(identity).users).toEqual([]);
  expect(repo.crossSeed.optimisticRegistration(operationId)?.status).toBe("removed");
  expect(db.query(`SELECT * FROM ${torrentRecords}`).all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_transfers").all()).toEqual([]);
  expect(links()).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
