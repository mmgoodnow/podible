import { resolveManagedSource } from "../media/managed-object";
import { bookContentRoot } from "./book-storage";
import { preferredBookFiles, supportsAudio, supportsEbook } from "@podible/books/files";
import { activateVerified, publicationFiles } from "@podible/engine/activation";
import { promises as fs } from "node:fs";
import path from "node:path";
import type { BookRow, MediaType } from "../app-types";
import { prepareBookFiles, verifyBookFiles, type FileInfo } from "./book-import-files";
import { reconcileBookStorage, type StorageAdoption } from "./book-publication";

/**
 * Filesystem-first scanner for existing libraries.
 *
 * It walks `libraryRoot/Author/Title`, creates missing book rows, and creates
 * assets for detected audio/ebook files when those file paths are not already
 * tracked in `asset_files`.
 */
type ScanResult = {
  booksCreated: number;
  assetsCreated: number;
};

function isHiddenOrBundleDir(name: string): boolean {
  const lower = name.toLowerCase();
  if (lower.startsWith(".")) return true;
  if (lower.endsWith(".app")) return true;
  return false;
}

async function safeReadDir(dir: string) {
  try {
    return await fs.readdir(dir, { withFileTypes: true });
  } catch {
    return [];
  }
}

async function listFiles(dir: string, contentRoot:string): Promise<FileInfo[]> {
  const entries = await safeReadDir(dir);
  const out: FileInfo[] = [];
  for (const entry of entries) {
    if (!entry.isFile() && !entry.isSymbolicLink()) continue;
    if (isHiddenOrBundleDir(entry.name)) continue;
    const fullPath = path.join(dir, entry.name);
    // Only a projected original can be rediscovered after an interrupted
    // scan. Ordinary view links and arbitrary symlinks are never inputs.
    let actual=fullPath;
    if (entry.isSymbolicLink()) {
      try { actual=resolveManagedSource(contentRoot,fullPath,true); } catch { continue; }
    }
    const stat = await fs.lstat(actual).catch(() => null);
    if (!stat || !stat.isFile()) continue;
    out.push({
      sourcePath: fullPath,
      ext: path.extname(entry.name).toLowerCase(),
      size: Number(stat.size),
      mtimeMs: Number(stat.mtimeMs),
    });
  }
  return out;
}

type ScannedBook = {
  id: number;
  created: boolean;
  hydrate(): Promise<void>;
  setCover(path: string): void;
  importFiles(media: MediaType, files: FileInfo[], reason: string): Promise<void>;
};

type Publication = {
  active(): void;
  transaction(commit: () => void): void;
  tracked(path: string): boolean;
  publish(media: MediaType, item: {
    kind: "single" | "multi"; mime: string; totalSize: number; durationMs: number | null;
    importNote: string; files: Awaited<ReturnType<typeof prepareBookFiles>>["assetFiles"];
  }, verified: string[], wordCount: number | null): void;
};

export type LibraryScan = {
  libraryRoot: string;
  active(): void;
  discover(title: string, author: string): ScannedBook;
  tracked(path: string): boolean;
  storage: StorageAdoption;
};

// A loose file has no release, producer or torrent registration. It still
// goes through the same adoption, physical proof and activation fence.
export async function importScannedFiles(book: Pick<BookRow, "id" | "title" | "author" | "word_count">,
  media: MediaType, files: FileInfo[], reason: string, bookPath: string, libraryRoot: string, scan: Publication) {
  const prepared = await prepareBookFiles(book, { id: null, book_id: book.id, media_type: media, files },
    bookPath, libraryRoot, { assertActive: scan.active });
  scan.active();
  const itemId = media + ":" + book.id;
  const read = () => publicationFiles([{ itemId, identity: prepared.localProof!, files: prepared.files }]);
  const selection = read();
  await activateVerified({
    batch: { scope: [itemId] }, initial: selection.bindings, bindings: () => read().bindings,
    assertActive: scan.active, transaction: scan.transaction,
    verify: () => verifyBookFiles(selection.files, prepared),
    unverified() { throw Error("Book files changed before import"); },
    promote(verified) {
      if (prepared.assetFiles.some(file => scan.tracked(file.sourcePath)))
        throw Error("Scanned files changed ownership during publication");
      scan.publish(media, {
        kind: prepared.selected.kind, mime: prepared.selected.mime, totalSize: prepared.totalSize,
        durationMs: media === "audio" ? prepared.durationMsTotal : null,
        importNote: "Filesystem scanner: " + reason, files: prepared.assetFiles,
      }, verified, prepared.wordCount);
    },
  });
  scan.active();
}

export async function scanLibraryRoot(scan: LibraryScan): Promise<ScanResult> {
  const { active, libraryRoot } = scan;
  active();
  async function adopt(bookId?: number) {
    active();
    const storage = await reconcileBookStorage(scan.storage, libraryRoot, active, bookId);
    if (storage.failures.length) throw new Error(`Book storage adoption failed: ${JSON.stringify(storage.failures)}`);
  }
  let booksCreated = 0;
  let assetsCreated = 0;

  const authorDirs = (await safeReadDir(libraryRoot))
    .filter((entry) => entry.isDirectory() && !isHiddenOrBundleDir(entry.name))
    .map((entry) => entry.name).sort();
  for (const author of authorDirs) {
    const authorPath = path.join(libraryRoot, author);
    const bookDirs = (await safeReadDir(authorPath))
      .filter((entry) => entry.isDirectory() && !isHiddenOrBundleDir(entry.name))
      .map((entry) => entry.name).sort();

    for (const bookDir of bookDirs) {
      const title = bookDir;
      const bookPath = path.join(authorPath, title);
      active();
      const files = await listFiles(bookPath,bookContentRoot(libraryRoot));
      const hasAudio = files.some(file => supportsAudio(file.ext));
      const hasEbook = files.some(file => supportsEbook(file.ext));
      if (!hasAudio && !hasEbook) {
        continue;
      }
      active();
      const book = scan.discover(title, author);
      booksCreated += Number(book.created);
      await book.hydrate();
      active();

      const hasCover = files.find(file => [".jpg", ".jpeg", ".png"].includes(file.ext));
      if (hasCover) book.setCover(hasCover.sourcePath);

      for (const media of ["audio", "ebook"] as const) {
        active();
        const selected = preferredBookFiles(files, media);
        if (!selected.files.length || selected.files.some(file => scan.tracked(file.sourcePath))) continue;
        await book.importFiles(media, selected.files, selected.reason);
        assetsCreated++;
      }
      await adopt(book.id);
    }
  }
  await adopt();
  return { booksCreated, assetsCreated };
}
