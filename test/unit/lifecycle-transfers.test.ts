import { migrateTransfers } from "../fixtures/cutover/files";
import { InventoryStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { rebuildInventory } from "../fixtures/cutover/application";
import { openDatabase } from "../../src/db";
import { convertAndStart, offlineDatabase } from "../fixtures/offline-lifecycle";
import { importTransfers } from "../fixtures/cutover/acquisitions";
import { torrentSql } from "../../src/db/lifecycle/transfers";
import { crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { TorrentRecordsRepo } from "../../src/media/torrent-records";
import { BooksRepo } from "../../src/repo";

const ref = { clientId: "transmission:" + randomUUID(), nativeId: "a".repeat(40) };
const location = { rootId: "movies", relativePath: "film" };
const proof = { key: "binding", bindingDigest: "digest", contextJson: "{}" };

function insertTorrent(db: Database, offer: string) {
  return Number(db.run(`INSERT INTO media_torrents(client_id,native_id,location_json,offer_key)
    VALUES(?,?,?,?)`, [ref.clientId, ref.nativeId, JSON.stringify(location), offer]).lastInsertRowid);
}

test("transfer migration retains metadata, indexes, numeric references and deleted high IDs", () => {
  using db = offlineDatabase();
  const id = insertTorrent(db, "offer");
  db.run(`UPDATE media_torrents SET root_path='/media',root_token='token',ownership_tag='Podible Movies',
    stewardship_binding_json=? WHERE id=?`, [JSON.stringify(proof), id]);
  db.exec(`CREATE INDEX torrent_by_offer ON media_torrents(offer_key);
    UPDATE media_torrents SET observation_json='{"old":true}';
    INSERT INTO tv_acquisition_pack_evidence VALUES(${id},'{}');
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key) VALUES(99,'old','old','{}','old');
    DELETE FROM media_torrents WHERE id=99;`);
  const before = db.query("SELECT * FROM media_torrents").all();
  const originalColumns = db.query("SELECT * FROM media_torrents").columnNames;
  rebuildInventory(db, () => {
    importTransfers(db);
    migrateTransfers(db);
    db.exec("CREATE TABLE book_torrent_owners(torrent_id INTEGER PRIMARY KEY,book_id INTEGER,created_at TEXT)");
    InventoryStore.migrateCustody(db);
  });
  const migrated = db.query(`SELECT * FROM ${torrentSql().records}`);
  expect(migrated.columnNames).toEqual(originalColumns);
  expect(migrated.all()).toEqual(before);
  expect(db.query("SELECT client_id,native_id FROM lifecycle_transfers WHERE id=?").get("torrent:" + id))
    .toEqual({ client_id: ref.clientId, native_id: ref.nativeId });
  expect(db.query("SELECT name FROM pragma_table_info('torrent_keys') WHERE name IN ('client_id','native_id','backend','root_path','root_token','ownership_tag','stewardship_binding_json')").all()).toEqual([]);
  expect(db.query("SELECT tbl_name FROM sqlite_schema WHERE name='torrent_by_offer'").get()).toEqual({ tbl_name: "torrent_keys" });
  expect(db.query("SELECT seq FROM sqlite_sequence WHERE name='torrent_keys'").get()).toEqual({ seq: 99 });
  for (const name of ["movie_acquisition_downloads", "tv_acquisition_downloads", "book_torrent_bindings",
    "tv_acquisition_rejections", "tv_acquisition_pack_evidence"]) {
    expect(db.query(`SELECT "table","to" FROM pragma_foreign_key_list(?) WHERE "from"='torrent_id'`).get(name))
      .toEqual({ table: "torrent_keys", to: "id" });
  }
  expect(db.query("SELECT type FROM sqlite_schema WHERE name='media_torrents'").all()).toEqual([]);
  expect(() => db.exec("DELETE FROM torrent_keys")).toThrow(/FOREIGN KEY/);
  expect(migrated.all()).toEqual(before);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("conversion does not reuse deleted IDs even when no transfers remain", () => {
  using db = offlineDatabase();
  const deleted = insertTorrent(db, "old");
  db.exec("DELETE FROM media_torrents");
  convertAndStart(db);
  expect(new TorrentRecordsRepo(db).reserve(ref, location, "new").id).toBeGreaterThan(deleted);
});

test("a new registration cannot claim an existing transfer without a local key", () => {
  using db = openDatabase(":memory:");
  db.run("INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('torrent:1',?,?)", [ref.clientId,ref.nativeId]);
  const records = new TorrentRecordsRepo(db);
  expect(records.byId(1)).toBeNull();
  expect(() => records.reserve(ref, location, "new")).toThrow("Transfer identity conflict");
  expect(db.query("SELECT * FROM torrent_keys").all()).toEqual([]);
  expect(db.query("SELECT id FROM lifecycle_transfers").values()).toEqual([["torrent:1"]]);
});

test("converted reservations register atomically and only update matching metadata", () => {
  using db = offlineDatabase();
  const oldId = insertTorrent(db, "first");
  convertAndStart(db);
  const records = new TorrentRecordsRepo(db);
  const repo = new BooksRepo(db);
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
  expect(db.query("SELECT k.observation_json,t.stewardship_binding_json FROM torrent_keys k JOIN lifecycle_transfers t ON t.id=k.transfer_id ORDER BY k.id").all()).toEqual([
    { observation_json: null, stewardship_binding_json: null },
    { observation_json: JSON.stringify(snapshot), stewardship_binding_json: JSON.stringify(proof) },
  ]);
  db.exec("INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('external','other','taken')");
  expect(() => records.reserve({ clientId: "other", nativeId: "taken" }, location, "conflict")).toThrow("identity conflict");
  expect(db.query("SELECT id FROM torrent_keys ORDER BY id").values()).toEqual([[oldId], [next.id]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("optimistic removal respects other acquisitions and anonymous seed links independently", () => {
  using db = offlineDatabase();
  db.exec("INSERT INTO managed_content_files VALUES('source','film.mkv',4,'{}','now')");
  convertAndStart(db);
  const repo = new BooksRepo(db);
  const operationId = randomUUID(), planId = "b".repeat(64);
  const command = crossSeedCommandSchema.parse({ operationId, scope: { media: "movie", targetId: 1 }, releaseId: 1 });
  const receipt = { command, commandHash: "hash", jobId: 1, createdAt: "now" };
  repo.crossSeed.saveReceipt(receipt);
  const { id: torrentId } = repo.reserveReuseTorrent(ref, location, "offer", command.scope, operationId);
  const transferId = "torrent:" + torrentId;
  db.run("INSERT INTO lifecycle_reuse_plans(operation_id,value_json,updated_at) VALUES(?,?,?)",
    [operationId, JSON.stringify({ operationId, planId, ref, location, torrentId, status: "monitoring",
      plan: { files:[{role:"content",source:{id:"source"}}] } }), "now"]);
  const finish = (ids: string[]) => repo.crossSeed.recordOutcome(receipt,
    { kind: "seeding", reason: "reuse", at: "now", torrentId }, ids);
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
  const producer = repo.transaction(() => repo.registrations.admit(identity,randomUUID()));
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
  expect(() => repo.crossSeed.markIncompatible(ref.nativeId, planId, "mismatch",operationId)).toThrow("ownership changed");
  repo.transaction(() => repo.registrations.release(identity,producer));
  db.exec("INSERT INTO lifecycle_versions(id,created_at) VALUES('unresolved','now')");
  db.run("INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id,expected_transfer) VALUES('unresolved',?,?,?)",
    [ref.clientId,ref.nativeId,transferId]);
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
  db.exec("DELETE FROM lifecycle_origin_holds");
  repo.crossSeed.markIncompatible(ref.nativeId, planId, "mismatch",operationId);
  expect(() => repo.transaction(() => repo.registrations.admit(identity,randomUUID()))).toThrow("admission is blocked");
  expect(() => finish(["source"])).toThrow("no longer belongs");
  expect(links()).toEqual([[transferId, "managed:source"]]);
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(true);
  db.exec("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('attempt','test','open','now')");
  db.query("INSERT INTO lifecycle_acquisition_transfers VALUES('attempt',?)").run(transferId);
  expect(repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
  expect(() => repo.crossSeed.completeOptimisticRemoval(operationId)).toThrow("Primary torrent cannot be removed");
  expect(repo.crossSeed.registrationOwner(ref)).toBe(operationId);
  expect(repo.reuseTorrent(ref)?.id).toBe(torrentId);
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
  expect(db.query("SELECT * FROM torrent_keys").all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_transfers").all()).toEqual([]);
  expect(links()).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
