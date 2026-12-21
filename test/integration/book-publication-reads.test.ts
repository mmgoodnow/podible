import {
  forChapterInputs, forChapterQueue, forCurrentBookQualityBaseline,
  forPreferredAudioManifestationsForBooks,
} from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { openDatabase } from "../../src/db";
import { chapterInputs, queueChapterAnalysisForBook, queueChapterAnalysisForManifestation } from "../../src/library/chapter-analysis";
import { preferredAudioManifestationsForBooks } from "../../src/library/media";
import { currentBookQualityBaseline } from "../../src/library/quality-state";
import { testStores } from "../fixtures/stores";
import { buildLibraryPlayback } from "../../src/application/playback";

function fixture(db: Database) {
  const repo = testStores(db);
  const { id: bookId } = repo.catalog.createBook({ title: "Atlas", author: "Author" });
  const edition = (preferredScore: number, kind: "ebook" | "audio" = "audio") =>
    repo.assets.addManifestation({ bookId, kind, preferredScore }).id;
  const add = (manifestationId: number, sequenceInManifestation = 0, mime = "audio/mpeg") =>
    repo.assets.addAsset({ bookId, manifestationId, sequenceInManifestation, kind: "single", mime,
      totalSize: 10, durationMs: 50, files: [{ path: `part-${manifestationId}-${sequenceInManifestation}`,
        start: 0, end: 10, size: 10, durationMs: 50 }] }).id;
  const reads = {
    assets: { editions: (id: number) => repo.assets.editions(id) },
    chapters: { transcript: (id: number) => repo.chapters.transcript(id) },
  };
  const playback = () => buildLibraryPlayback(reads, "https://example.test", bookId);
  return { repo, bookId, edition, add, playback };
}

test("playback follows sealed membership order rather than container positions", () => {
  using db = openDatabase(":memory:");
  const { repo, edition, add, playback } = fixture(db);
  const id = edition(0);
  const second = add(id, 1), first = add(id);
  db.run("UPDATE assets SET sequence_in_manifestation=1-sequence_in_manifestation WHERE manifestation_id=?", [id]);
  expect(repo.assets.getManifestationWithContainers(id)?.containers.map(c => c.asset.id)).toEqual([first, second]);
  db.run("UPDATE lifecycle_version_files SET sequence=1-sequence WHERE version_id=?", ["book:" + id]);
  expect(playback().audio).toBeNull();
  expect(() => add(id, 2)).toThrow("Incomplete version membership");
  expect(repo.assets.hasAssetFilePath(`part-${id}-2`)).toBe(false);
  expect(playback().audio).toBeNull();
});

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
  expect(currentBookQualityBaseline(forCurrentBookQualityBaseline(repo), bookId, "audio")?.id).toBe(selected);
  expect(currentBookQualityBaseline(forCurrentBookQualityBaseline(repo), bookId, "ebook")?.id).toBe(text);
  expect(preferredAudioManifestationsForBooks(forPreferredAudioManifestationsForBooks(repo))[0]?.containers.map(c => c.asset.id)).toEqual([first, second]);
  const job = await queueChapterAnalysisForBook(forChapterQueue(repo), bookId);
  expect(chapterInputs(forChapterInputs(repo), job!)?.text?.asset.id).toBe(epub);
  const activity = () => repo.activityReads.bookJobs([job!.id]).get(job!.id);
  expect(activity()).toMatchObject({ audio_ready: 1, ebook_ready: 1 });
  db.exec("UPDATE lifecycle_publications SET status='staged'");
  expect(activity()).toMatchObject({ audio_ready: 0, ebook_ready: 0 });
  expect(repo.transferMetrics.publishedCounts()).toMatchObject({ books: 0, ebooks: 0, audiobooks: 0 });
  expect(playback()).toMatchObject({ audio: null, ebook: null });
  expect(repo.catalog.getBook(bookId)?.status).not.toBe("imported");
  expect(preferredAudioManifestationsForBooks(forPreferredAudioManifestationsForBooks(repo))).toEqual([]);
  expect(currentBookQualityBaseline(forCurrentBookQualityBaseline(repo), bookId, "audio")).toBeNull();
  expect(await queueChapterAnalysisForBook(forChapterQueue(repo), bookId)).toBeNull();
  const explicit = await queueChapterAnalysisForManifestation(forChapterQueue(repo), bookId, other);
  expect(chapterInputs(forChapterInputs(repo), explicit!)?.audio.manifestation.id).toBe(other);
  expect(chapterInputs(forChapterInputs(repo), explicit!)?.text).toBeNull();
  expect(await queueChapterAnalysisForManifestation(forChapterQueue(repo), bookId, pending)).toBeNull();
});

test("playback rejects missing parts, unsupported ebooks and damaged version links", async () => {
  using db = openDatabase(":memory:");
  const {repo, bookId, edition, add, playback} = fixture(db);
  const selected = edition(0), partial = edition(-2), gap = edition(-2);
  add(selected);
  add(partial);
  edition(20);
  add(gap, 0);
  add(gap, 2);
  add(edition(0, "ebook"), 0, "application/octet-stream");
  expect(playback().audio?.manifestationId).toBe(selected);
  expect(playback().audioOptions.map(a => a.manifestationId)).toEqual([selected]);
  expect(playback().ebook).toBeNull();
  expect(repo.transferMetrics.publishedCounts()).toMatchObject({ books: 1, ebooks: 0, audiobooks: 1 });
  repo.assets.setManifestationPreference(selected, -1);
  expect(repo.catalog.getBook(bookId)?.audioStatus).not.toBe("imported");
  expect(playback().audio).toBeNull();
  expect(playback().audioOptions.map(a => a.manifestationId)).toEqual([selected]);
  expect(await queueChapterAnalysisForBook(forChapterQueue(repo), bookId)).toBeNull();
  repo.assets.addAsset({ bookId, manifestationId: partial, sequenceInManifestation: 1, kind: "single",
    mime: "audio/mpeg", totalSize: 10, durationMs: 50,
    files: [{ path: "restored", start: 0, end: 9, size: 10, durationMs: 50 }] });
  repo.assets.setManifestationPreference(partial, 10);
  expect(playback().audio?.manifestationId).toBe(partial);
  expect(playback().audio).toMatchObject({ durationMs: 100, sizeBytes: 20 });
  expect(currentBookQualityBaseline(forCurrentBookQualityBaseline(repo), bookId, "audio")?.facts).toMatchObject({
    assets: [{ sizeBytes: 10 }, { sizeBytes: 10 }],
  });
  expect(repo.assets.getManifestationWithContainers(partial)?.containers).toHaveLength(2);
  db.run("DELETE FROM lifecycle_version_files WHERE version_id=? AND sequence=1", ["book:" + partial]);
  expect(playback().audio).toBeNull();
  expect(repo.assets.getManifestationWithContainers(partial)).toBeNull();
  expect(repo.transferMetrics.publishedCounts().books).toBe(0);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
