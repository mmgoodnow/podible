import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { bookInventory } from "../fixtures/current-inventory";
import { BookAssets } from "../../src/library/book-assets";
import { BookReleases } from "../../src/library/book-releases";

function start(db: Database, hasActiveWork = (_id: number) => false) {
  return new BookAssets(db, () => {}, hasActiveWork);
}

const file = (path: string, start = 0) => ({ path, start, end: start + 10, size: 10, durationMs: 50 });
const input = (manifestationId: number, path: string, mime = "audio/mpeg") => ({
  bookId: 7, manifestationId, kind: "single" as const, mime, totalSize: 10, durationMs: 50, files: [file(path)],
});
const active = (db: Database) => db.query(
  "SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id"
).values();

test("edition facts and keys survive preference changes across playable editions", () => {
  using db = bookInventory();
  const assets = start(db);
  const audio = { bookId: 7, kind: "audio" } as const;
  assets.ensureManifestation("parts", { ...audio, label:"Dramatized", language:"en" });
  assets.addManifestation(audio);
  assets.addManifestation({ ...audio, preferredScore:-1 });
  assets.addManifestation({ ...audio, preferredScore:99 });
  for (let i = 0; i < 2; i++) assets.addManifestation({ bookId:7, kind:"ebook" });
  assets.addAsset(input(1,"one"));
  assets.addAsset({ ...input(1,"two"), sequenceInManifestation:1 });
  assets.addAsset(input(2,"other","audio/mp4"));
  assets.addAsset(input(3,"hidden"));
  assets.addAsset(input(5,"story.epub","application/epub+zip"));
  assets.addAsset(input(6,"story.pdf","application/pdf"));
  expect(assets.listManifestationsByBook(7)).toHaveLength(6);
  expect(assets.getManifestation(1)).toMatchObject({label:"Dramatized",language:"en",duration_ms:100,total_size:20});
  expect(assets.ensureManifestation("parts", {bookId:7,kind:"audio"}).id).toBe(1);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='manifestations'").all()).toEqual([]);
  expect(() => db.exec("SELECT created_at FROM manifestation_keys")).toThrow(/created_at/);
  db.run("UPDATE lifecycle_versions SET created_at='changed' WHERE id='book:1'");
  expect(assets.getManifestation(1)?.created_at).toBe("changed");
  expect(active(db)).toEqual([["audio:7", "book:1"], ["ebook:7", "book:5"]]);
  assets.setManifestationPreference(6, 1);
  // Score changes are metadata. Only an explicit publication may switch editions.
  expect(assets.getManifestation(6)?.preferred_score).toBe(1);
  expect(active(db)).toEqual([["audio:7", "book:1"], ["ebook:7", "book:5"]]);
  assets.setManifestationPreference(6, -1);
  assets.setManifestationPreference(5, -1);
  expect(active(db)).toEqual([["audio:7", "book:1"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("publication excludes empty editions and non-downloadable singleton ebooks", () => {
  using db = bookInventory();
  const assets = start(db);
  assets.addManifestation({ bookId:7, kind:"audio", language:"en" });
  assets.addManifestation({ bookId:7, kind:"audio", preferredScore:10 });
  assets.addManifestation({ bookId:7, kind:"ebook" });
  assets.addAsset(input(1,"playable"));
  assets.addAsset(input(3,"unsupported","application/octet-stream"));
  expect(active(db)).toEqual([["audio:7", "book:1"]]);
  assets.setManifestationPreference(1, -1);
  expect(active(db)).toEqual([]);
  assets.addAsset(input(2, "replacement"));
  expect(active(db)).toEqual([["audio:7", "book:2"]]);
});

test("container changes reorder files and preserve per-file sources without replacing the active edition", () => {
  using db = bookInventory();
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
  expect(active(db)).toEqual([["audio:7", "book:" + incumbent.id]]);
  expect(assets.deleteAsset(pair.id)).toBe(true);
  db.exec("DROP TRIGGER preserve_member");
  expect(files()).toEqual([{ path: "third", sequence: 0, acquisition_id: "book:" + release.id }]);
  expect(source()).toBe("book:" + release.id);
  expect(active(db)).toEqual([["audio:7", "book:" + incumbent.id]]);
  assets.setManifestationPreference(parts.id, 1);
  expect(active(db)).toEqual([["audio:7", "book:" + incumbent.id]]);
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
  using db = bookInventory();
  const assets = start(db);
  const audio = { bookId: 7, kind: "audio" } as const;
  const first = assets.addManifestation(audio);
  const second = assets.addManifestation({ ...audio, preferredScore: 1 });
  const firstAsset = assets.addAsset(input(first.id, "first"));
  assets.addAsset(input(second.id, "second"));
  expect(active(db)).toEqual([["audio:7", "book:" + first.id]]);
  const snapshot = () => ({
    editions: assets.listManifestationsByBook(7), assets: assets.listAssetsByBook(7), active: active(db),
    files: db.query("SELECT * FROM lifecycle_files ORDER BY id").values(),
    versions: db.query("SELECT * FROM lifecycle_version_files ORDER BY version_id").values(),
  });
  const before = snapshot();
  db.exec(`
    CREATE TEMP TRIGGER block_publish BEFORE INSERT ON lifecycle_publications
      BEGIN SELECT RAISE(ABORT,'publication blocked'); END;
    CREATE TEMP TRIGGER block_update BEFORE UPDATE ON lifecycle_publications
      BEGIN SELECT RAISE(ABORT,'publication blocked'); END;
    CREATE TEMP TRIGGER block_delete BEFORE DELETE ON lifecycle_publications
      BEGIN SELECT RAISE(ABORT,'publication blocked'); END;
  `);
  expect(() => assets.addAsset({...input(first.id, "third"), sequenceInManifestation:1})).toThrow("publication blocked");
  expect(snapshot()).toEqual(before);
  expect(() => assets.setManifestationPreference(first.id, -1)).toThrow("publication blocked");
  expect(snapshot()).toEqual(before);
  expect(() => assets.deleteAsset(firstAsset.id)).toThrow("publication blocked");
  expect(snapshot()).toEqual(before);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
