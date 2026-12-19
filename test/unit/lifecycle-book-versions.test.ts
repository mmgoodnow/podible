import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import type { ManifestationRow } from "../../src/app-types";
import { convertAndStart, offlineDatabase } from "../fixtures/offline-lifecycle";
import { BookAssets } from "../../src/library/book-assets";
import { BookReleases } from "../../src/library/book-releases";

function fixture() {
  const db = offlineDatabase();
  db.exec("INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Atlas','Author','then','then')");
  return db;
}

function start(db: Database, hasActiveWork = (_id: number) => false) {
  convertAndStart(db);
  return new BookAssets(db, () => {}, hasActiveWork);
}

const file = (path: string, start = 0) => ({ path, start, end: start + 10, size: 10, durationMs: 50 });
const input = (manifestationId: number, path: string, mime = "audio/mpeg") => ({
  bookId: 7, manifestationId, kind: "single" as const, mime, totalSize: 10, durationMs: 50, files: [file(path)],
});
const active = (db: Database) => db.query(
  "SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id"
).values();

test("conversion preserves edition facts and keys and publishes the preferred playable editions", () => {
  using db = fixture();
  db.exec(`
    INSERT INTO manifestations(id,book_id,kind,label,language,duration_ms,total_size,preferred_score,created_at,updated_at,acquisition_key) VALUES
      (1,7,'audio','Dramatized','en',100,20,0,'then','then','parts'),
      (2,7,'audio',NULL,NULL,50,10,0,'then','then',NULL),
      (3,7,'audio',NULL,NULL,50,10,-1,'then','then',NULL),
      (4,7,'audio',NULL,NULL,NULL,0,99,'then','then',NULL),
      (5,7,'ebook',NULL,NULL,NULL,10,0,'then','then',NULL),
      (6,7,'ebook',NULL,NULL,NULL,10,0,'then','then',NULL);
    INSERT INTO assets(id,book_id,kind,mime,total_size,manifestation_id,created_at,updated_at) VALUES
      (1,7,'single','audio/mpeg',10,1,'then','then'), (2,7,'single','audio/mpeg',10,1,'then','then'),
      (3,7,'single','audio/mp4',10,2,'then','then'), (4,7,'single','audio/mpeg',10,3,'then','then'),
      (5,7,'single','application/epub+zip',10,5,'then','then'), (6,7,'single','application/pdf',10,6,'then','then');
    INSERT INTO asset_files(asset_id,path,size,start,end,duration_ms,updated_at) VALUES
      (1,'one',10,0,10,50,'then'), (2,'two',10,0,10,50,'then'), (3,'other',10,0,10,50,'then'),
      (4,'hidden',10,0,10,50,'then'), (5,'story.epub',10,0,10,0,'then'), (6,'story.pdf',10,0,10,0,'then');
  `);
  const before = db.query<ManifestationRow, []>(
    "SELECT * FROM manifestations ORDER BY preferred_score DESC,created_at DESC,id DESC").all();
  const assets = start(db);
  expect(assets.listManifestationsByBook(7)).toEqual(before);
  expect(assets.ensureManifestation("parts", {bookId:7,kind:"audio"}).id).toBe(1);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='manifestations'").all()).toEqual([]);
  expect(() => db.exec("SELECT created_at FROM manifestation_keys")).toThrow(/created_at/);
  db.run("UPDATE lifecycle_versions SET created_at='changed' WHERE id='book:1'");
  expect(assets.getManifestation(1)?.created_at).toBe("changed");
  expect(active(db)).toEqual([["audio:7", "book:1"], ["ebook:7", "book:5"]]);
  assets.setManifestationPreference(6, 1);
  expect(active(db)).toEqual([["audio:7", "book:1"], ["ebook:7", "book:6"]]);
  assets.setManifestationPreference(6, -1);
  assets.setManifestationPreference(5, -1);
  expect(active(db)).toEqual([["audio:7", "book:1"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("conversion excludes fileless containers and non-downloadable singleton ebooks", () => {
  using db = fixture();
  db.exec(`
    ALTER TABLE manifestations DROP COLUMN language;
    ALTER TABLE manifestations ADD COLUMN language TEXT;
    INSERT INTO manifestations(id,book_id,kind,language,total_size,preferred_score,created_at,updated_at) VALUES
      (1,7,'audio','en',10,0,'then','then'), (2,7,'audio',NULL,10,10,'then','then'),
      (3,7,'ebook',NULL,10,0,'then','then');
    INSERT INTO assets(id,book_id,kind,mime,total_size,manifestation_id,created_at,updated_at) VALUES
      (1,7,'single','audio/mpeg',10,1,'then','then'), (2,7,'single','audio/mpeg',10,2,'then','then'),
      (3,7,'single','application/octet-stream',10,3,'then','then');
    INSERT INTO asset_files(asset_id,path,size,start,end,duration_ms,updated_at) VALUES
      (1,'playable',10,0,10,50,'then'), (3,'unsupported',10,0,10,0,'then');
  `);
  const assets = start(db);
  expect(active(db)).toEqual([["audio:7", "book:1"]]);
  assets.setManifestationPreference(1, -1);
  expect(active(db)).toEqual([]);
  assets.addAsset(input(2, "replacement"));
  expect(active(db)).toEqual([["audio:7", "book:2"]]);
});

test("container changes reorder files, preserve per-file sources and reselect or prune the version", () => {
  using db = fixture();
  let busy = false;
  const assets = start(db, () => busy);
  const release = new BookReleases(db, () => {}).create({ bookId: 7, provider: "fixture", title: "Atlas",
    mediaType: "audio", infoHash: "a".repeat(40), url: "fixture" });
  const ebook = assets.addManifestation({ bookId: 7, kind: "ebook" });
  expect(() => assets.addAsset({ ...input(ebook.id, "wrong", "application/pdf"), sourceReleaseId: release.id }))
    .toThrow("does not match book or format");
  expect(assets.pruneEmptyManifestationIfUnreferenced(ebook.id)).toBe(true);
  const audio = { bookId: 7, kind: "audio" } as const;
  const incumbent = assets.addManifestation(audio);
  const other = assets.addAsset(input(incumbent.id, "other", "audio/mp4"));
  const parts = assets.ensureManifestation("parts", audio);
  expect(assets.ensureManifestation("parts", audio).id).toBe(parts.id);
  const version = "book:" + parts.id;
  const source = () => db.query<{ acquisition_id: string | null }, [string]>(
    "SELECT acquisition_id FROM lifecycle_versions WHERE id=?"
  ).get(version)?.acquisition_id;
  const files = () => db.query<{ path: string; sequence: number; acquisition_id: string | null }, [string]>(`
    SELECT f.path,v.sequence,s.acquisition_id FROM lifecycle_version_files v
    JOIN lifecycle_files f ON f.id=v.file_id LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    WHERE v.version_id=? ORDER BY v.sequence`).all(version);
  const sourced = { ...input(parts.id, "third"), sequenceInManifestation: 1, sourceReleaseId: release.id, importKey: "third" };
  const third = assets.addAsset(sourced);
  expect(assets.addAsset(sourced).id).toBe(third.id);
  expect(source()).toBe("book:" + release.id);
  expect(active(db)).toEqual([["audio:7", "book:" + incumbent.id]]);
  db.exec(`CREATE TEMP TRIGGER preserve_member BEFORE DELETE ON lifecycle_version_files
    WHEN OLD.version_id='${version}' AND OLD.file_id=(SELECT id FROM lifecycle_files WHERE path='third')
    BEGIN SELECT RAISE(ABORT,'rewrote untouched member'); END`);
  expect(assets.pruneEmptyManifestationIfUnreferenced(parts.id)).toBe(false);
  const pair = assets.addAsset({ ...input(parts.id, "first"), kind: "multi", totalSize: 20,
    files: [file("second", 10), file("first")] });
  expect(source()).toBeNull();
  expect(files()).toEqual([
    { path: "first", sequence: 0, acquisition_id: null },
    { path: "second", sequence: 1, acquisition_id: null },
    { path: "third", sequence: 2, acquisition_id: "book:" + release.id },
  ]);
  expect(active(db)).toEqual([["audio:7", version]]);
  expect(assets.deleteAsset(pair.id)).toBe(true);
  db.exec("DROP TRIGGER preserve_member");
  expect(files()).toEqual([{ path: "third", sequence: 0, acquisition_id: "book:" + release.id }]);
  expect(source()).toBe("book:" + release.id);
  expect(active(db)).toEqual([["audio:7", "book:" + incumbent.id]]);
  assets.setManifestationPreference(parts.id, 1);
  expect(active(db)).toEqual([["audio:7", version]]);
  busy = true;
  expect(assets.deleteAsset(third.id)).toBe(true);
  expect(source()).toBeNull();
  expect(files()).toEqual([]);
  expect(assets.getManifestation(parts.id)).toMatchObject({ total_size: 0, duration_ms: null });
  expect(active(db)).toEqual([["audio:7", "book:" + incumbent.id]]);
  busy = false;
  expect(assets.pruneEmptyManifestationIfUnreferenced(parts.id)).toBe(true);
  expect(assets.getManifestation(parts.id)).toBeNull();
  expect(source()).toBeUndefined();
  expect(assets.deleteAsset(other.id)).toBe(true);
  expect(active(db)).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_version_items").all()).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("publication failure rolls back claims, preference changes and cascading asset deletion", () => {
  using db = fixture();
  const assets = start(db);
  const audio = { bookId: 7, kind: "audio" } as const;
  const first = assets.addManifestation(audio);
  const second = assets.addManifestation({ ...audio, preferredScore: 1 });
  const third = assets.addManifestation({ ...audio, preferredScore: 2 });
  assets.addAsset(input(first.id, "first"));
  const secondAsset = assets.addAsset(input(second.id, "second"));
  const snapshot = () => ({
    editions: assets.listManifestationsByBook(7), assets: assets.listAssetsByBook(7), active: active(db),
    files: db.query("SELECT * FROM lifecycle_files ORDER BY id").values(),
    versions: db.query("SELECT * FROM lifecycle_version_files ORDER BY version_id").values(),
  });
  const before = snapshot();
  db.exec(`
    CREATE TEMP TRIGGER block_publish BEFORE INSERT ON lifecycle_publications
      BEGIN SELECT RAISE(ABORT,'publication blocked'); END;
  `);
  expect(() => assets.addAsset(input(third.id, "third"))).toThrow("publication blocked");
  expect(snapshot()).toEqual(before);
  expect(() => assets.setManifestationPreference(first.id, 2)).toThrow("publication blocked");
  expect(snapshot()).toEqual(before);
  expect(() => assets.deleteAsset(secondAsset.id)).toThrow("publication blocked");
  expect(snapshot()).toEqual(before);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
