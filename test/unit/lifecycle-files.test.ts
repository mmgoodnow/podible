import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration, runMigrations } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { upgradeInstallation } from "../../src/db/lifecycle/upgrade";
import { BookAssets } from "../../src/library/book-assets";
import { BookReleases } from "../../src/library/book-releases";
import { claimManagedFile, managedFile } from "../../src/media/file-inventory";

const file = { path: "/old/one", sourcePath: "/seed/one", size: 10, start: 0, end: 10, durationMs: 42, title: "One" };
const video = { id: "video", relativePath: "video.mkv", sizeBytes: 99, probe: { width: 720 } };

function setup(db: Database) {
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  db.exec("INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Atlas','Author','then','then')");
  const assets = new BookAssets(db, () => {}, () => false);
  const edition = assets.addManifestation({ bookId: 7, kind: "audio" });
  const input = { bookId: 7, manifestationId: edition.id, kind: "single" as const, mime: "audio/mpeg",
    totalSize: file.size, files: [file] };
  return { assets, input };
}

test("revision 21 retains its file view on interruption and retries without changing the recording", () => {
  using db = new Database(":memory:");
  const { assets, input } = setup(db);
  const asset = assets.addAsset(input);
  const before = assets.getAssetFiles(asset.id);
  convertApplication(db);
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
  using db = new Database(":memory:");
  const { assets, input } = setup(db);
  const asset = assets.addAsset(input);
  const [first] = assets.getAssetFiles(asset.id);
  assets.relocateAssetFile(first!.id, file.path, "/canonical/one");
  db.transaction(() => claimManagedFile(db, video, "then"))();
  db.exec("INSERT INTO media_content_losses VALUES('video','movie-target',1,'op','now')");
  const before = assets.getAssetFiles(asset.id);
  const managed = db.query("SELECT * FROM managed_content_files").get();
  convertApplication(db);
  expect(assets.getAssetFiles(asset.id)).toEqual(before);
  expect(db.query("SELECT * FROM managed_content_files").get()).toEqual(managed);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='asset_files'").get()).toBeNull();
  expect(() => db.exec("DELETE FROM managed_content_files")).toThrow();
  for (const [table, parent] of [["lifecycle_version_files","lifecycle_files"], ["media_content_losses","managed_content_file_keys"]]) {
    expect(db.query(`SELECT "table" FROM pragma_foreign_key_list(?) WHERE "from"='file_id'`).values(table))
      .toEqual([[parent]]);
  }
  expect(() => db.exec("DELETE FROM managed_content_file_keys")).toThrow();
  db.exec("UPDATE lifecycle_files SET path='changed',size_bytes=15");
  expect(assets.getAssetFiles(asset.id)[0]).toEqual({ ...before[0], path: "changed", size: 15 });
  expect(managedFile(db, video.id)).toEqual({ relative_path: "changed", size_bytes: 15, probe_json: JSON.stringify(video.probe) });
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("book claims refresh proofs, preserve deleted IDs and clean up both direct and cascading deletes", () => {
  using db = new Database(":memory:");
  const { assets, input } = setup(db);
  const release = new BookReleases(db, () => {}).create({ bookId: 7, provider: "fixture", providerGuid: "guid",
    title: "Atlas", mediaType: "audio", infoHash: "a".repeat(40), url: "fixture" });
  db.run("INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key) VALUES(5,'client',?,'{}','key')",
    [release.info_hash]);
  db.run("INSERT INTO book_torrent_bindings VALUES(5,7,?,'then')", [release.id]);
  const old = assets.addAsset(input);
  const deletedId = assets.getAssetFiles(old.id)[0]!.id;
  db.run("INSERT INTO cross_seed_file_history VALUES(?,5,'seed','then')", ["book-file:" + deletedId]);
  db.run("DELETE FROM assets WHERE id=?", [old.id]);
  convertApplication(db);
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
  using db = new Database(":memory:");
  const { assets, input } = setup(db);
  convertApplication(db);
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
  using db = new Database(":memory:");
  setup(db);
  convertApplication(db);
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
