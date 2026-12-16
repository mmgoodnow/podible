import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { BookAssets } from "../../src/library/book-assets";
import { BookReleases } from "../../src/library/book-releases";

function setup(db: Database, hasActiveWork = (_id: number) => false) {
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  db.exec("INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Atlas','Author','then','then')");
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
  using db = new Database(":memory:");
  const assets = setup(db);
  const audio = { bookId: 7, kind: "audio" } as const;
  const ebook = { bookId: 7, kind: "ebook" } as const;
  const parts = assets.ensureManifestation("parts", { ...audio, label: "Dramatized", language: "EN" });
  assets.addAsset(input(parts.id, "one"));
  assets.addAsset(input(parts.id, "two"));
  assets.addAsset(input(assets.addManifestation(audio).id, "other", "audio/mp4"));
  assets.addAsset(input(assets.addManifestation({ ...audio, preferredScore: -1 }).id, "hidden"));
  assets.addManifestation({ ...audio, preferredScore: 99 });
  const epub = assets.addManifestation(ebook);
  assets.addAsset(input(epub.id, "story.epub", "application/epub+zip"));
  const pdf = assets.addManifestation(ebook);
  assets.addAsset(input(pdf.id, "story.pdf", "application/pdf"));
  const before = assets.listManifestationsByBook(7);

  convertApplication(db);
  expect(assets.listManifestationsByBook(7)).toEqual(before);
  expect(assets.ensureManifestation("parts", audio).id).toBe(parts.id);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name='manifestations'").all()).toEqual([]);
  expect(() => db.exec("SELECT created_at FROM manifestation_keys")).toThrow(/created_at/);
  db.run("UPDATE lifecycle_versions SET created_at='changed' WHERE id=?", ["book:" + parts.id]);
  expect(assets.getManifestation(parts.id)?.created_at).toBe("changed");
  expect(active(db)).toEqual([["audio:7", "book:" + parts.id], ["ebook:7", "book:" + epub.id]]);
  assets.setManifestationPreference(pdf.id, 1);
  expect(active(db)).toEqual([["audio:7", "book:" + parts.id], ["ebook:7", "book:" + pdf.id]]);
  assets.setManifestationPreference(pdf.id, -1);
  assets.setManifestationPreference(epub.id, -1);
  expect(active(db)).toEqual([["audio:7", "book:" + parts.id]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("conversion excludes fileless containers and non-downloadable singleton ebooks", () => {
  using db = new Database(":memory:");
  const assets = setup(db);
  db.exec("ALTER TABLE manifestations DROP COLUMN language; ALTER TABLE manifestations ADD COLUMN language TEXT");
  const audio = { bookId: 7, kind: "audio" } as const;
  const playable = assets.addManifestation({ ...audio, language: "en" });
  assets.addAsset(input(playable.id, "playable"));
  const empty = assets.addManifestation({ ...audio, preferredScore: 10 });
  const missing = assets.addAsset(input(empty.id, "missing"));
  db.run("DELETE FROM asset_files WHERE asset_id=?", [missing.id]);
  const ebook = assets.addManifestation({ bookId: 7, kind: "ebook" });
  assets.addAsset(input(ebook.id, "unsupported", "application/octet-stream"));
  convertApplication(db);
  expect(active(db)).toEqual([["audio:7", "book:" + playable.id]]);
  assets.setManifestationPreference(playable.id, -1);
  expect(active(db)).toEqual([]);
  assets.addAsset(input(empty.id, "replacement"));
  expect(active(db)).toEqual([["audio:7", "book:" + empty.id]]);
});

test("container changes reorder files, preserve per-file sources and reselect or prune the version", () => {
  using db = new Database(":memory:");
  let busy = false;
  const assets = setup(db, () => busy);
  convertApplication(db);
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
  using db = new Database(":memory:");
  const assets = setup(db);
  convertApplication(db);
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
