import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { finalizeJobJournalMigration, initializeApplication, openDatabase } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { upgradeInstallation } from "../../src/db/lifecycle/upgrade";
import { chapterInputs, queueChapterAnalysisForBook, queueChapterAnalysisForManifestation } from "../../src/library/chapter-analysis";
import { preferredAudioManifestationsForBooks } from "../../src/library/media";
import { currentBookQualityBaseline } from "../../src/library/quality-state";
import { BooksRepo } from "../../src/repo";
import { buildLibraryPlayback } from "../../src/rpc/shared";

function fixture(db: Database) {
  const repo = new BooksRepo(db);
  const { id: bookId } = repo.catalog.createBook({ title: "Atlas", author: "Author" });
  const edition = (preferredScore: number, kind: "ebook" | "audio" = "audio") =>
    repo.assets.addManifestation({ bookId, kind, preferredScore }).id;
  const add = (manifestationId: number, sequenceInManifestation = 0, mime = "audio/mpeg") =>
    repo.assets.addAsset({ bookId, manifestationId, sequenceInManifestation, kind: "single", mime,
      totalSize: 10, durationMs: 50, files: [{ path: `part-${manifestationId}-${sequenceInManifestation}`,
        start: 0, end: 10, size: 10, durationMs: 50 }] }).id;
  const playback = () => buildLibraryPlayback(repo, new Request("https://example.test"), bookId);
  return { repo, bookId, edition, add, playback };
}

test("all default readers follow a saved publication, not the highest score or a staged alternative", async () => {
  using db = openDatabase(":memory:");
  const { repo, bookId, edition, add, playback } = fixture(db);
  const selected = edition(0), other = edition(10), pending = edition(-2);
  const second = add(selected, 1), first = add(selected);
  add(other);
  add(pending);
  const text = edition(0, "ebook");
  const epub = add(text, 0, "application/epub+zip");
  add(edition(10, "ebook"), 0, "application/epub+zip");
  for (const [kind, id] of [["audio", selected], ["ebook", text]] as const)
    db.run("UPDATE lifecycle_publications SET version_id=? WHERE item_id=? AND status='active'",
      ["book:" + id, kind + ":" + bookId]);
  expect(playback().audio?.manifestationId).toBe(selected);
  expect(playback().audioOptions.map(a => a.manifestationId)).toEqual([other, selected]);
  expect(playback().ebook?.assetId).toBe(epub);
  expect(currentBookQualityBaseline(repo, bookId, "audio")?.id).toBe(selected);
  expect(currentBookQualityBaseline(repo, bookId, "ebook")?.id).toBe(text);
  expect(preferredAudioManifestationsForBooks(repo)[0]?.containers.map(c => c.asset.id)).toEqual([first, second]);
  const job = await queueChapterAnalysisForBook(repo, bookId);
  expect(chapterInputs(repo, job!)?.text?.asset.id).toBe(epub);
  const activity = () => repo.activityReads.bookJobs([job!.id]).get(job!.id);
  expect(activity()).toMatchObject({ audio_ready: 1, ebook_ready: 1 });
  db.exec("UPDATE lifecycle_publications SET status='staged'");
  expect(activity()).toMatchObject({ audio_ready: 0, ebook_ready: 0 });
  expect(repo.transferMetrics.publishedCounts()).toMatchObject({ books: 0, ebooks: 0, audiobooks: 0 });
  expect(playback()).toMatchObject({ audio: null, ebook: null });
  expect(repo.catalog.getBook(bookId)?.status).not.toBe("imported");
  expect(preferredAudioManifestationsForBooks(repo)).toEqual([]);
  expect(currentBookQualityBaseline(repo, bookId, "audio")).toBeNull();
  expect(await queueChapterAnalysisForBook(repo, bookId)).toBeNull();
  const explicit = await queueChapterAnalysisForManifestation(repo, bookId, other);
  expect(chapterInputs(repo, explicit!)?.audio.manifestation.id).toBe(other);
  expect(chapterInputs(repo, explicit!)?.text).toBeNull();
  expect(await queueChapterAnalysisForManifestation(repo, bookId, pending)).toBeNull();
});

test("revision 11 upgrades only broken active editions and rolls back on publication failure", () => {
  using db = openDatabase(":memory:");
  const { bookId, edition, add, playback } = fixture(db);
  const fallback = edition(0), broken = edition(1);
  add(fallback);
  add(broken);
  const epub = add(edition(0, "ebook"), 0, "application/epub+zip");
  const other = fixture(db);
  other.add(other.edition(0));
  db.run("DELETE FROM lifecycle_publications WHERE item_id=?", ["audio:" + other.bookId]);
  db.run("DELETE FROM lifecycle_version_files WHERE version_id=?", ["book:" + broken]);
  db.exec(`UPDATE lifecycle_installation SET revision=11;
    CREATE TEMP TRIGGER stop_upgrade BEFORE INSERT ON lifecycle_publications
      BEGIN SELECT RAISE(ABORT,'cannot publish'); END;`);
  expect(() => upgradeInstallation(db)).toThrow("cannot publish");
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[11]]);
  expect(db.query("SELECT count(*) FROM manifestation_keys").values()).toEqual([[4]]);
  db.exec("DROP TRIGGER stop_upgrade");
  upgradeInstallation(db);
  expect(playback().audio?.manifestationId).toBe(fallback);
  expect(playback().ebook?.assetId).toBe(epub);
  expect(other.playback().audio).toBeNull();
  expect(db.query("SELECT item_id FROM lifecycle_publications ORDER BY item_id").values())
    .toEqual([["audio:" + bookId], ["ebook:" + bookId]]);
});

test("conversion and playback reject missing parts, unsupported ebooks and damaged version links", async () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  const bookId = 1, selected = 1, partial = 2;
  db.exec(`
    INSERT INTO books(id,title,author,added_at,updated_at) VALUES(1,'Atlas','Author','then','then');
    INSERT INTO manifestations(id,book_id,kind,total_size,preferred_score,created_at,updated_at) VALUES
      (1,1,'audio',10,0,'then','then'), (2,1,'audio',20,10,'then','then'),
      (3,1,'audio',10,20,'then','then'), (4,1,'audio',20,30,'then','then'),
      (5,1,'ebook',10,0,'then','then');
    WITH parts(id,edition,position) AS (VALUES
      (1,1,0), (2,2,0), (3,2,1), (4,3,0), (5,4,0), (6,4,2), (7,5,0)
    )
    INSERT INTO assets(id,book_id,kind,mime,total_size,duration_ms,manifestation_id,sequence_in_manifestation,created_at,updated_at)
      SELECT id,1,'single',CASE WHEN edition=5 THEN 'application/octet-stream' ELSE 'audio/mpeg' END,
        10,50,edition,position,'then','then' FROM parts;
    -- The second part of edition 2 and all of edition 3 lack files. Edition 4 skips a position.
    INSERT INTO asset_files(asset_id,path,size,start,end,duration_ms,updated_at)
      SELECT id,'part-' || id,10,0,9,50,'then' FROM assets WHERE id NOT IN (3,4);
  `);
  convertApplication(db);
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const playback = () => buildLibraryPlayback(repo, new Request("https://example.test"), bookId);
  expect(playback().audio?.manifestationId).toBe(selected);
  expect(playback().audioOptions.map(a => a.manifestationId)).toEqual([selected]);
  expect(playback().ebook).toBeNull();
  expect(repo.transferMetrics.publishedCounts()).toMatchObject({ books: 1, ebooks: 0, audiobooks: 1 });
  repo.assets.setManifestationPreference(selected, -1);
  expect(repo.catalog.getBook(bookId)?.audioStatus).not.toBe("imported");
  expect(playback().audio).toBeNull();
  expect(playback().audioOptions.map(a => a.manifestationId)).toEqual([selected]);
  expect(await queueChapterAnalysisForBook(repo, bookId)).toBeNull();
  repo.assets.addAsset({ bookId, manifestationId: partial, sequenceInManifestation: 1, kind: "single",
    mime: "audio/mpeg", totalSize: 10, durationMs: 50,
    files: [{ path: "restored", start: 0, end: 9, size: 10, durationMs: 50 }] });
  expect(playback().audio?.manifestationId).toBe(partial);
  expect(playback().audio).toMatchObject({ durationMs: 100, sizeBytes: 20 });
  expect(currentBookQualityBaseline(repo, bookId, "audio")?.facts).toMatchObject({
    assets: [{ sizeBytes: 10 }, { sizeBytes: 10 }],
  });
  expect(repo.assets.getManifestationWithContainers(partial)?.containers).toHaveLength(2);
  db.run("DELETE FROM lifecycle_version_files WHERE version_id=? AND sequence=1", ["book:" + partial]);
  expect(playback().audio).toBeNull();
  expect(repo.assets.getManifestationWithContainers(partial)).toBeNull();
  expect(repo.transferMetrics.publishedCounts().books).toBe(0);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
