import {
  forBookViewEntries, forBuildManifestationChapters, forGetBookTranscriptStatus,
  forReconcileBookStorage,
} from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { reconcileBookStorage } from "../../src/library/book-publication";
import { bookViewEntries } from "../../src/library/book-storage";
import { getBookTranscriptStatus } from "../../src/library/chapter-analysis";
import { streamAudioManifestation } from "../../src/library/media";

test("legacy books become rebuildable views without changing IDs, bytes, or paid transcript identity", async () => {
  const temporary = await fs.mkdtemp(path.join(os.tmpdir(), "book-publication-"));
  const root = await fs.realpath(temporary);
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  try {
    const library = path.join(root, "library");
    const oldPath = path.join(library, ".podible", "downloads", "Original.m4b");
    await fs.mkdir(path.dirname(oldPath), { recursive: true });
    const bytes = Buffer.from("synthetic audiobook bytes");
    await fs.writeFile(oldPath, bytes);
    const originalStat = await fs.stat(oldPath);
    const book = repo.catalog.createBook({ title: "Original", author: "Writer" });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
    const asset = repo.assets.addAsset({ bookId: book.id, manifestationId: manifestation.id,
      kind: "single", mime: "audio/mp4", totalSize: bytes.length, durationMs: 10000,
      files: [{ path: oldPath, size: bytes.length, start: 0, end: bytes.length - 1, durationMs: 10000 }] });
    const originalFile = repo.assets.getAssetFiles(asset.id)[0]!;
    const options = { apiKeyConfigured: true, manifestationId: manifestation.id };
    const before = await getBookTranscriptStatus(forGetBookTranscriptStatus(repo), book.id, options);
    const fingerprint = before.currentFingerprint!;
    repo.chapters.saveAnalysis({ manifestationId: manifestation.id, status: "succeeded", source: "agent",
      algorithmVersion: "fixture", fingerprint, chaptersJson: JSON.stringify([{ startTime: 0, title: "Chapter 1" }]) });
    repo.chapters.saveTranscript({ manifestationId: manifestation.id, status: "succeeded", source: "openai",
      algorithmVersion: "fixture", fingerprint, transcriptPath: "/existing-paid-transcript.json" });

    const result = await reconcileBookStorage(forReconcileBookStorage(repo), library);
    expect(result.failures).toEqual([]);
    expect(result.adopted).toBe(1);
    const file = repo.assets.getAssetFiles(asset.id)[0]!;
    expect(file.id).toBe(originalFile.id);
    expect(file.identity_path).toBe(oldPath);
    expect(file.updated_at).toBe(originalFile.updated_at);
    expect(repo.assets.getAsset(asset.id)).toEqual(asset);
    expect(await fs.stat(file.path).then((stat) => stat.ino)).toBe(originalStat.ino);
    expect((await fs.lstat(file.path)).isSymbolicLink()).toBe(false);
    expect(await fs.readlink(oldPath)).toBe(file.path);
    expect((await getBookTranscriptStatus(forGetBookTranscriptStatus(repo), book.id, options)).status).toBe("current");
    expect(repo.chapters.transcript(manifestation.id)?.fingerprint).toBe(fingerprint);
    const firstView = bookViewEntries(forBookViewEntries(repo), library)[0]!;
    expect((await fs.lstat(path.join(library, firstView.relativePath))).isSymbolicLink()).toBe(true);

    db.query("UPDATE books SET title = ?, author = ? WHERE id = ?").run("Renamed", "Renamed Writer", book.id);
    await reconcileBookStorage(forReconcileBookStorage(repo), library);
    const renamedView = bookViewEntries(forBookViewEntries(repo), library)[0]!;
    expect(renamedView.relativePath).not.toBe(firstView.relativePath);
    expect(await fs.lstat(path.join(library, firstView.relativePath)).catch(() => null)).toBeNull();
    expect(await fs.readFile(path.join(library, renamedView.relativePath))).toEqual(bytes);
    await fs.unlink(path.join(library, renamedView.relativePath));
    await reconcileBookStorage(forReconcileBookStorage(repo), library);
    expect(await fs.readFile(path.join(library, renamedView.relativePath))).toEqual(bytes);
    expect(repo.assets.getAssetFiles(asset.id)[0]?.path).toBe(file.path);
    expect((await getBookTranscriptStatus(forGetBookTranscriptStatus(repo), book.id, options)).currentFingerprint).toBe(fingerprint);
    expect(repo.jobs.listJobsByType("chapter_analysis")).toHaveLength(0);
    const response = await streamAudioManifestation(new Request("http://fixture/stream/m/1.m4a"), forBuildManifestationChapters(repo), manifestation,
      [{ asset, files: repo.assets.getAssetFiles(asset.id) }]);
    expect(Buffer.from(await response.arrayBuffer())).toEqual(bytes);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});
