import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import type { AssetFileRow } from "../../src/app-types";
import { convertAndStart, offlineDatabase } from "../fixtures/offline-lifecycle";
import { upgradeInstallation } from "../../src/db/lifecycle/upgrade";
import { BookAssets } from "../../src/library/book-assets";
import { BookReleases } from "../../src/library/book-releases";
import { claimManagedFile, managedFile } from "../../src/media/file-inventory";

const file = { path: "/old/one", sourcePath: "/seed/one", size: 10, start: 0, end: 10, durationMs: 42, title: "One" };
const video = { id: "video", relativePath: "video.mkv", sizeBytes: 99, probe: { width: 720 } };

function fixture() {
  const db = offlineDatabase();
  db.exec(`INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Atlas','Author','then','then');
    INSERT INTO manifestations(id,book_id,kind,total_size,created_at,updated_at) VALUES(1,7,'audio',0,'then','then')`);
  return db;
}

function start(db: Database) {
  convertAndStart(db);
  const assets = new BookAssets(db, () => {}, () => false);
  const input = { bookId: 7, manifestationId: 1, kind: "single" as const, mime: "audio/mpeg",
    totalSize: file.size, files: [file] };
  return { assets, input };
}

test("revision 21 retains its file view on interruption and retries without changing the recording", () => {
  using db = fixture();
  const { assets, input } = start(db);
  const asset = assets.addAsset(input);
  const before = assets.getAssetFiles(asset.id);
  db.exec(`
    UPDATE lifecycle_installation SET revision=21;
    CREATE VIEW asset_files AS SELECT k.id,k.asset_id,f.path,k.source_path,f.size_bytes AS size,
      k.start,k.end,k.duration_ms,k.title,k.updated_at,k.identity_path
      FROM asset_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id;
    CREATE TRIGGER interrupt BEFORE UPDATE ON lifecycle_installation
      BEGIN SELECT RAISE(ABORT,'interrupted'); END;`);
  expect(() => upgradeInstallation(db)).toThrow("interrupted");
  expect(db.query("SELECT * FROM asset_files").all()).toEqual(before);
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[21]]);
  db.exec("DROP TRIGGER interrupt");
  upgradeInstallation(db);
  upgradeInstallation(db);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='asset_files'").get()).toBeNull();
  expect(assets.getAssetFiles(asset.id)).toEqual(before);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("conversion preserves file metadata and references without the asset file view", () => {
  using db = fixture();
  db.exec(`UPDATE manifestations SET total_size=10;
    INSERT INTO assets(id,book_id,kind,mime,total_size,manifestation_id,created_at,updated_at)
      VALUES(1,7,'single','audio/mpeg',10,1,'then','then');
    INSERT INTO asset_files(asset_id,path,source_path,size,start,end,duration_ms,title,updated_at,identity_path)
      VALUES(1,'/canonical/one','/seed/one',10,0,10,42,'One','then','/old/one');
    INSERT INTO managed_content_files VALUES('video','video.mkv',99,'{"width":720}','then');
    INSERT INTO media_content_losses VALUES('video','movie-target',1,'op','now')`);
  const before = db.query<AssetFileRow, []>("SELECT * FROM asset_files WHERE asset_id=1").all();
  const managed = db.query<NonNullable<ReturnType<typeof managedFile>>, []>(
    "SELECT relative_path,size_bytes,probe_json FROM managed_content_files WHERE id='video'").get();
  const { assets } = start(db);
  expect(assets.getAssetFiles(1)).toEqual(before);
  expect(managedFile(db,video.id)).toEqual(managed);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name IN ('asset_files','managed_content_files')").all()).toEqual([]);
  for (const [table, parent] of [["lifecycle_version_files","lifecycle_files"], ["media_content_losses","managed_content_file_keys"]]) {
    expect(db.query(`SELECT "table" FROM pragma_foreign_key_list(?) WHERE "from"='file_id'`).values(table))
      .toEqual([[parent]]);
  }
  expect(() => db.exec("DELETE FROM managed_content_file_keys")).toThrow();
  db.exec("UPDATE lifecycle_files SET path='changed',size_bytes=15");
  expect(assets.getAssetFiles(1)[0]).toEqual({ ...before[0], path: "changed", size: 15 });
  expect(managedFile(db, video.id)).toEqual({ relative_path: "changed", size_bytes: 15, probe_json: JSON.stringify(video.probe) });
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("book claims refresh proofs, preserve deleted IDs and clean up both direct and cascading deletes", () => {
  using db = fixture();
  const deletedId = 42;
  db.exec(`INSERT INTO releases(id,book_id,provider,provider_guid,title,media_type,info_hash,url,snatched_at,status,updated_at)
      VALUES(1,7,'fixture','guid','Atlas','audio','${"a".repeat(40)}','fixture','then','snatched','then');
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key)
      SELECT 5,'client',info_hash,'{}','key' FROM releases;
    INSERT INTO book_torrent_bindings VALUES(5,7,1,'then');
    INSERT INTO assets(id,book_id,kind,mime,total_size,manifestation_id,created_at,updated_at)
      VALUES(1,7,'single','audio/mpeg',10,1,'then','then');
    INSERT INTO asset_files(id,asset_id,path,size,start,end,duration_ms,updated_at)
      VALUES(${deletedId},1,'old',10,0,10,42,'then');
    INSERT INTO cross_seed_file_history VALUES('book-file:${deletedId}',5,'seed','then');
    DELETE FROM assets WHERE id=1`);
  const { assets, input } = start(db);
  const release = new BookReleases(db, () => {}).get(1)!;
  const proofs = () => db.query("SELECT transfer_id,file_id FROM lifecycle_transfer_files ORDER BY file_id").values();
  const replacement = assets.addAsset(input);
  expect(assets.getAssetFiles(replacement.id)[0]!.id).toBeGreaterThan(deletedId);
  expect(proofs()).toEqual([]);
  db.exec(`CREATE TEMP TRIGGER block_proof BEFORE INSERT ON lifecycle_version_transfers
    BEGIN SELECT RAISE(ABORT,'proof blocked'); END`);
  expect(() => assets.addAsset({ ...input, sourceReleaseId: release.id })).toThrow("proof blocked");
  for (const table of ["assets", "asset_file_keys", "lifecycle_files"])
    expect(db.query("SELECT count(*) FROM " + table).values()).toEqual([[1]]);
  db.exec("DROP TRIGGER block_proof");
  const bound = assets.addAsset({ ...input, sourceReleaseId: release.id });
  const id = assets.getAssetFiles(bound.id)[0]!.id;
  expect(proofs()).toEqual([["torrent:5", "asset:" + id]]);
  db.run("DELETE FROM asset_file_keys WHERE asset_id=?", [replacement.id]);
  expect(db.query("SELECT id FROM lifecycle_files").values()).toEqual([["asset:" + id]]);
  expect(assets.deleteAsset(bound.id)).toBe(true);
  expect(proofs()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_files").all()).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("converted adoption is conditional, retryable and atomic with the first identity path", () => {
  using db = fixture();
  const { assets, input } = start(db);
  const asset = assets.addAsset(input);
  const current = () => assets.getAssetFiles(asset.id)[0]!;
  const id = current().id;
  db.exec(`CREATE TEMP TRIGGER block_identity BEFORE UPDATE OF identity_path ON asset_file_keys
    BEGIN SELECT RAISE(ABORT,'blocked'); END`);
  expect(() => assets.relocateAssetFile(id, file.path, "/first")).toThrow("blocked");
  expect(current()).toMatchObject({ path: file.path, identity_path: null });
  db.exec("DROP TRIGGER block_identity");
  assets.relocateAssetFile(id, file.path, "/first");
  assets.relocateAssetFile(id, file.path, "/first");
  expect(() => assets.relocateAssetFile(id, file.path, "/second")).toThrow("changed");
  assets.relocateAssetFile(id, "/first", "/second");
  expect(current()).toMatchObject({ path: "/second", identity_path: file.path, source_path: file.sourcePath });
});

test("managed claims retain strict insert, identical reuse and unique path semantics", () => {
  using db = fixture();
  convertAndStart(db);
  const claim = db.transaction((value: typeof video, reuse = false) =>
    claimManagedFile(db, value, "now", reuse ? JSON.stringify : undefined));
  claim(video);
  claim(video, true);
  expect(() => claim(video)).toThrow();
  expect(() => claim({ ...video, probe: { width: 1080 } }, true)).toThrow("different content");
  expect(() => claim({ ...video, id: "other" })).toThrow();
  expect(managedFile(db, "other")).toBeNull();
  expect(db.query("SELECT id FROM managed_content_file_keys").values()).toEqual([[video.id]]);
  expect(db.query("SELECT * FROM lifecycle_files").values()).toEqual([["managed:video", video.relativePath, video.sizeBytes]]);
  db.exec("DELETE FROM managed_content_file_keys");
  expect(db.query("SELECT * FROM lifecycle_files").all()).toEqual([]);
});
