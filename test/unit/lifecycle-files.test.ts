import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { bookInventory } from "../fixtures/current-inventory";
import { InventoryStore } from "@podible/lifecycle/store";
import { bindTransfer } from "../../src/db/lifecycle/bindings";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { BookAssets } from "../../src/library/book-assets";
import { BookReleases } from "../../src/library/book-releases";
import { claimManagedFile, managedFile } from "../../src/media/file-inventory";

const file = { path: "/old/one", sourcePath: "/seed/one", size: 10, start: 0, end: 10, durationMs: 42, title: "One" };
const video = { id: "video", relativePath: "video.mkv", sizeBytes: 99, probe: { width: 720 } };

function start(db: Database) {
  const assets = new BookAssets(db, () => {});
  assets.addManifestation({bookId:7,kind:"audio"});
  const input = { bookId: 7, manifestationId: 1, kind: "single" as const, mime: "audio/mpeg",
    totalSize: file.size, files: [file] };
  return { assets, input };
}

test("shared file storage preserves metadata and references without the asset file view", () => {
  using db = bookInventory();
  const { assets,input } = start(db);
  const asset = assets.addAsset(input);
  const [original] = assets.getAssetFiles(asset.id);
  assets.relocateAssetFile(original!.id,file.path,"/canonical/one");
  const before = assets.getAssetFiles(asset.id);
  expect(before[0]).toMatchObject({path:"/canonical/one",identity_path:file.path,source_path:file.sourcePath,
    size:10,start:0,end:10,duration_ms:42,title:"One"});
  db.transaction(() => claimManagedFile(db,video,"now"))();
  db.exec("INSERT INTO media_content_losses VALUES('video','movie-target',1,'op','now')");
  expect(managedFile(db,video.id)).toEqual({relative_path:video.relativePath,size_bytes:99,probe_json:JSON.stringify(video.probe)});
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
  using db = bookInventory();
  const { assets, input } = start(db);
  const release = new BookReleases(db, () => {}).create({bookId:7,provider:"fixture",providerGuid:"guid",
    title:"Atlas",mediaType:"audio",infoHash:"a".repeat(40),url:"fixture"});
  const torrent = new TorrentRecordsRepo(db).reserve({clientId:"client",nativeId:release.info_hash},
    {rootId:"books",relativePath:"atlas"},"key");
  const transfer = "torrent:" + torrent.id;
  const old = assets.addManifestation({bookId:7,kind:"audio"});
  const deleted = assets.addAsset({...input,manifestationId:old.id});
  const deletedId = assets.getAssetFiles(deleted.id)[0]!.id;
  db.transaction(() => {
    const inventory = new InventoryStore(db);
    inventory.claimCustody(transfer,"book:7");
    bindTransfer(db,"book",release.id,torrent.id);
    inventory.recordSeed(transfer,torrent.id,"seed","then",
      [{key:"book-file:" + deletedId,id:"asset:" + deletedId,mayArriveLater:true}]);
  })();
  expect(db.run("DELETE FROM assets WHERE id=?", [deleted.id]).changes).toBe(1);
  const proofs = () => db.query("SELECT transfer_id,file_id FROM lifecycle_transfer_files ORDER BY file_id").values();
  const replacement = assets.addAsset(input);
  expect(assets.getAssetFiles(replacement.id)[0]!.id).toBeGreaterThan(deletedId);
  expect(proofs()).toEqual([]);
  db.exec(`CREATE TEMP TRIGGER block_proof BEFORE INSERT ON lifecycle_version_origins
    BEGIN SELECT RAISE(ABORT,'proof blocked'); END`);
  expect(() => assets.addAsset({ ...input, sourceReleaseId: release.id })).toThrow("proof blocked");
  for (const table of ["assets", "asset_file_keys", "lifecycle_files"])
    expect(db.query("SELECT count(*) FROM " + table).values()).toEqual([[1]]);
  db.exec("DROP TRIGGER block_proof");
  const bound = assets.addAsset({ ...input, sourceReleaseId: release.id });
  const id = assets.getAssetFiles(bound.id)[0]!.id;
  expect(proofs()).toEqual([[transfer, "asset:" + id]]);
  db.run("DELETE FROM asset_file_keys WHERE asset_id=?", [replacement.id]);
  expect(db.query("SELECT id FROM lifecycle_files").values()).toEqual([["asset:" + id]]);
  expect(db.run("DELETE FROM assets WHERE id=?", [bound.id]).changes).toBe(1);
  expect(proofs()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_files").all()).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("file adoption is conditional, retryable and atomic with the first identity path", () => {
  using db = bookInventory();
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
  using db = bookInventory();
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
