import { assertActive, type Lease } from "@podible/application/capabilities";
import { preferredBookFiles, supportsAudio, supportsEbook } from "@podible/books/files";
import { promises as fs } from "node:fs";
import path from "node:path";

import { importReleaseFromPath } from "./importer";
import { reconcileBookStorage } from "./book-publication";

import { hydrateBookFromOpenLibrary } from "./hydration";
import type { Access } from "../runtime/store-ports";

type ScanStores = Parameters<typeof hydrateBookFromOpenLibrary>[0] &
  Parameters<typeof importReleaseFromPath>[0] & Access<"assets">;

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

type FileInfo = {
  sourcePath: string;
  ext: string;
  size: number;
  mtimeMs: number;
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

async function listFiles(dir: string): Promise<FileInfo[]> {
  const entries = await safeReadDir(dir);
  const out: FileInfo[] = [];
  for (const entry of entries) {
    if (!entry.isFile()) continue;
    if (isHiddenOrBundleDir(entry.name)) continue;
    const fullPath = path.join(dir, entry.name);
    const stat = await fs.stat(fullPath).catch(() => null);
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

/**
 * Import loose files that already exist under the library root into the
 * database model. This does not call rTorrent or perform search/snatch.
 */
export async function scanLibraryRoot<C extends { readonly repo: ScanStores } & Lease>(repo: ScanStores, libraryRoot: string, ctx?: C): Promise<ScanResult> {
  // The execution-scoped repository fences every mutation inside its transaction.
  repo = ctx?.repo ?? repo;
  assertActive(ctx);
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
      assertActive(ctx);
      const files = await listFiles(bookPath);
      const hasAudio = files.some(file => supportsAudio(file.ext));
      const hasEbook = files.some(file => supportsEbook(file.ext));
      if (!hasAudio && !hasEbook) {
        continue;
      }
      const discovered = repo.transaction(() => {
        assertActive(ctx);
        const existing = repo.catalog.findBookByTitleAuthor(title, author);
        return { id: (existing ?? repo.catalog.createBook({ title, author })).id, created: !existing };
      });
      booksCreated += Number(discovered.created);
      const book = repo.catalog.getBookRow(discovered.id);
      if (!book) throw new Error(`Scanned book ${discovered.id} was removed during refresh`);
      const hydrated = repo.catalog.getBook(book.id);
      if (hydrated) {
        await hydrateBookFromOpenLibrary(repo, hydrated, ctx);
      }

      const hasCover = files.find((file) => [".jpg", ".jpeg", ".png"].includes(file.ext));
      if (hasCover) {
        assertActive(ctx);
        repo.catalog.updateBookMetadata(discovered.id, { coverPath: hasCover.sourcePath });
      }

      for (const media of ["audio","ebook"] as const) {
        assertActive(ctx);
        const selected = preferredBookFiles(files,media);
        if (!selected.files.length || selected.files.some(file=>repo.assets.hasAssetFilePath(file.sourcePath))) continue;
        await importReleaseFromPath(repo,{id:null,book_id:book.id,media_type:media,files:selected.files},bookPath,libraryRoot,{
          importNote:"Filesystem scanner: "+selected.reason,
          assertActive:()=>assertActive(ctx),
        });
        assetsCreated++;
      }
      const storage = await reconcileBookStorage(repo, libraryRoot, () => assertActive(ctx), book.id);
      if (storage.failures.length) throw new Error(`Book storage adoption failed: ${JSON.stringify(storage.failures)}`);
    }
  }

  const storage = await reconcileBookStorage(repo, libraryRoot, () => assertActive(ctx));
  if (storage.failures.length) throw new Error(`Book storage adoption failed: ${JSON.stringify(storage.failures)}`);
  return { booksCreated, assetsCreated };
}
