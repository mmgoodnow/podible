import { supportsAudio, supportsEbook } from "@podible/books/files";
import { fileClaims } from "@podible/engine/rules";
import { activateVerified, destinationResult, publicationFiles, recoverCommitted } from "@podible/engine/activation";
import { physicalFileProof } from "../media/file-inventory";
import { constants, promises as fs } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";

import { getDurationSeconds } from "../media/probe-cache";
import { normalizeAudioExt } from "../media/metadata";
import { computeEpubWordCount } from "./chapter-analysis";
import { inferLanguageFromReleaseTitles } from "@podible/policy/language";
import { type BookStorageRepo, adoptBookContent, bookViewDirectory, reconcileBookView, prepareBookStorage } from "./book-storage";
import { readCanonicalDownload, resolveDownloadFile } from "../media/canonical-download";
import { runCopyDispatch, scheduleBookCopies } from "../media/reuse-dispatch";

import type { BooksRepo } from "../repo";
import type { AssetKind, MediaType, ReleaseRow } from "../app-types";

/**
 * Release importer that materializes downloader output as library assets.
 *
 * Reserved downloader objects are finalized in place; legacy files are hardlinked. Library names
 * are a declarative symlink view, never the identity of an imported file.
 */
type ImportResult = {
  assetId: number;
  linkedFiles: string[];
};

type FileInfo = {
  sourcePath: string;
  ext: string;
  size: number;
  mtimeMs: number;
};

export type ImportInspectionFile = {
  sourcePath: string;
  relativePath: string;
  ext: string;
  size: number;
  mtimeMs: number;
  supportedAudio: boolean;
  supportedEbook: boolean;
};

type ImportReleaseOptions = {
  assertActive?: () => void;
  assertWanted?: () => void;
  canResumeFailed?: () => boolean;
  onViewFailure?: () => void;
  selectedPaths?: string[];
  selection?: "inventory" | "parts";
  manifestationId?: number | null;
  sequenceInManifestation?: number | null;
  importNote?: string | null;
  importKey?: string;
  producerJobId?: number;
};

async function walkFiles(root: string, allowDeclaredLinks = false): Promise<string[]> {
  const stat = await fs.stat(root);
  if (stat.isFile()) {
    return [root];
  }

  const entries = await fs.readdir(root, { withFileTypes: true });
  const out: string[] = [];
  for (const entry of entries) {
    const full = path.join(root, entry.name);
    if (entry.isFile() || (allowDeclaredLinks && entry.isSymbolicLink())) {
      out.push(full);
    } else if (entry.isDirectory()) {
      out.push(...(await walkFiles(full, allowDeclaredLinks)));
    }
  }
  return out;
}

async function collectFiles(basePath: string, contentRoot?: string): Promise<FileInfo[]> {
  const declared = contentRoot ? await readCanonicalDownload(contentRoot, basePath) : null;
  const files = await walkFiles(basePath, Boolean(declared));
  const out: FileInfo[] = [];
  for (const file of files) {
    if (declared) {
      if (file === path.join(basePath, ".podible-book-torrent.json")) continue;
      const expected = declared.files.find(entry => path.join(basePath, entry.path) === file);
      if (!expected) throw new Error("Unexpected file in canonical download layout");
      await resolveDownloadFile(contentRoot!, basePath, file, expected.size);
    }
    const stat = await fs.stat(file);
    if (!stat.isFile()) continue;
    out.push({
      sourcePath: file,
      ext: path.extname(file).toLowerCase(),
      size: Number(stat.size),
      mtimeMs: Number(stat.mtimeMs)
    });
  }
  return out;
}

function selectDiscoveredFiles(
  files: FileInfo[],
  selectedPaths: string[] | undefined,
  selectionRoot: string
): FileInfo[] {
  if (!selectedPaths || selectedPaths.length === 0) {
    return files;
  }

  const discovered = new Map(files.map((file) => [path.resolve(file.sourcePath), file]));
  const chosen: FileInfo[] = [];
  const seen = new Set<string>();

  for (const selected of selectedPaths) {
    const resolved = path.isAbsolute(selected) ? path.resolve(selected) : path.resolve(selectionRoot, selected);
    if (seen.has(resolved)) continue;
    const file = discovered.get(resolved);
    if (!file) {
      throw new Error(`Selected path not found in source set: ${selected}`);
    }
    chosen.push(file);
    seen.add(resolved);
  }

  if (chosen.length === 0) {
    throw new Error("No selected files to import");
  }
  return chosen;
}

function pickAudioCandidates(files: FileInfo[]): FileInfo[] {
  const largest = files.filter(file => normalizeAudioExt(file.ext) === "m4a")
    .sort((a, b) => b.size - a.size)[0];
  return largest ? [largest] : files.filter(file => file.ext === ".mp3")
    .sort((a, b) => a.sourcePath.localeCompare(b.sourcePath));
}

function pickEbookCandidate(files: FileInfo[]): { kind: AssetKind; files: FileInfo[]; mime: string } | null {
  const epub = files.find((file) => file.ext === ".epub");
  if (epub) {
    return {
      kind: "single",
      files: [epub],
      mime: "application/epub+zip"
    };
  }
  const pdf = files.find((file) => file.ext === ".pdf");
  if (pdf) {
    return {
      kind: "single",
      files: [pdf],
      mime: "application/pdf"
    };
  }
  return null;
}

// Only an explicit rejection of the downloaded files justifies looking
// for a replacement. Storage, verification and DB errors are retryable.
export class ImportSelectionError extends Error {}

function chooseFilesForMedia(
  mediaType: MediaType,
  discovered: FileInfo[],
  selectionRoot: string,
  options: ImportReleaseOptions
): { kind: AssetKind; files: FileInfo[]; mime: string } {
  const files = selectDiscoveredFiles(discovered, options.selectedPaths, selectionRoot);
  // The deterministic worker supplies the downloader's inventory (including
  // sidecars and other formats), not a manual or reviewed part list.
  const explicit = !!options.selectedPaths?.length && options.selection !== "inventory";
  if (mediaType === "audio") {
    // Explicit paths are ordered parts of one asset, not competing editions.
    const parts = explicit ? files : pickAudioCandidates(files);
    if (!parts.length) throw new ImportSelectionError("No supported audio files found for import");
    const format = normalizeAudioExt(parts[0]!.ext);
    if (parts.some(file => !supportsAudio(file.ext) || normalizeAudioExt(file.ext) !== format))
      throw new ImportSelectionError("Select only MP3 files or only MPEG-4 audio files");
    return { kind: parts.length === 1 ? "single" : "multi", files: parts,
      mime: format === "m4a" ? "audio/mp4" : "audio/mpeg" };
  }
  if (explicit && files.length !== 1) throw new ImportSelectionError("Select exactly one ebook file");
  const picked = pickEbookCandidate(files);
  if (!picked) throw new ImportSelectionError("No supported ebook files found for import");
  return picked;
}

/**
 * Build one asset from downloader output and attach it to the release's book.
 * Source bytes are never moved; view failure can be retried after DB publication.
 */
export async function importReleaseFromPath(
  repo: {
    bookReleases: Pick<BooksRepo["bookReleases"], "get" | "setStatus">;
    assets: Pick<BooksRepo["assets"], "getAssetFiles" | "findAssetByImportKey" | "findAssetByProducer" | "addManifestation" | "addAsset">;
    catalog: Pick<BooksRepo["catalog"], "updateBookMetadata">;
  } & BookStorageRepo & Parameters<typeof scheduleBookCopies>[0],
  release: ReleaseRow,
  basePath: string | null,
  libraryRoot: string,
  options: ImportReleaseOptions = {}
): Promise<ImportResult> {
  const book = repo.catalog.getBookRow(release.book_id);
  if (!book) {
    throw new Error(`Book ${release.book_id} not found`);
  }
  const assertActive = options.assertActive ?? (() => {});
  const committed = () => {
    const asset = options.producerJobId !== undefined ? repo.assets.findAssetByProducer(options.producerJobId)
      : options.importKey ? repo.assets.findAssetByImportKey(options.importKey) : null;
    if (asset && (!asset.manifestation_id || asset.book_id !== release.book_id || asset.source_release_id !== release.id ||
      (options.manifestationId != null && asset.manifestation_id !== options.manifestationId) ||
      (options.sequenceInManifestation != null && asset.sequence_in_manifestation !== options.sequenceInManifestation)))
      throw new Error("Import replay belongs to another book or release");
    return asset;
  };
  const finish = () => {
    assertActive();
    const current = repo.bookReleases.get(release.id);
    if (!current || current.book_id !== book.id || current.media_type !== release.media_type || current.info_hash !== release.info_hash ||
        (current.status === "failed" && (release.status !== "failed" || !options.canResumeFailed?.())))
      throw new Error("Book release changed during import");
    if (current.status !== "imported") repo.bookReleases.setStatus(current.id, "imported");
    return scheduleBookCopies(repo, release);
  };
  const afterCommit = async (assetId: number, dispatchId?: string) => {
    try {
      await reconcileBookView(repo, libraryRoot, assertActive, assetId);
    } catch (error) {
      assertActive();
      if (!options.onViewFailure) throw error;
      options.onViewFailure();
    }
    assertActive();
    runCopyDispatch(repo, dispatchId);
  };
  const itemId = `${release.media_type}:${book.id}`;
  const existing = committed();
  if (existing) {
    const files = await recoverCommitted({
      assertActive,
      transaction: commit => repo.transaction(commit),
      read() {
        const asset = committed();
        if (!asset || asset.id !== existing.id) return [];
        return [{ itemId, identity: JSON.stringify(asset), files: repo.assets.getAssetFiles(asset.id) }];
      },
      verify: async files => files.reduce((sum, file) => sum + file.size, 0) === existing.total_size &&
        await physicalFileProof(files) !== null,
      changed: "Import changed during recovery",
      unavailable: "Committed import files are unavailable",
      acknowledge: finish,
      reconcile: dispatchId => afterCommit(existing.id, dispatchId),
    });
    if (!files) throw new Error("Import changed during recovery");
    return { assetId: existing.id, linkedFiles: files.map(file => file.path) };
  }
  if (!basePath) throw new Error("Missing committed import");

  const baseStat = await fs.stat(basePath);
  if ((await fs.lstat(basePath)).isSymbolicLink()) throw new Error("Import source must not be a symlink");
  const discovered = await collectFiles(basePath, await prepareBookStorage(libraryRoot));
  const selectionRoot = baseStat.isFile() ? path.dirname(basePath) : basePath;
  const selected = chooseFilesForMedia(release.media_type, discovered, selectionRoot, options);

  const item = { media: release.media_type, id: book.id };
  const claim = fileClaims([item], discovered, file => file.sourcePath, { multipart: true });
  const claimed = selected.files.map(file => claim(file.sourcePath, [item]));

  let cursor = 0;
  let durationMsTotal = 0;

  const assetFiles: Array<{
    path: string;
    sourcePath: string;
    size: number;
    start: number;
    end: number;
    durationMs: number;
    title?: string | null;
  }> = [];

  for (const [index, file] of claimed.entries()) {
    const identity = createHash("sha256").update(JSON.stringify([
      release.id, index, file.sourcePath, file.size, file.mtimeMs
    ])).digest("hex");
    const linkedPath = await adoptBookContent(libraryRoot, await fs.realpath(file.sourcePath), identity);

    const durationSeconds = release.media_type === "audio" ? (getDurationSeconds(linkedPath, file.mtimeMs) ?? 0) : 0;
    const durationMs = Math.max(0, Math.round(durationSeconds * 1000));
    const start = cursor;
    const end = Math.max(start, start + file.size - 1);
    cursor += file.size;
    durationMsTotal += durationMs;

    assetFiles.push({
      path: linkedPath,
      sourcePath: file.sourcePath,
      size: file.size,
      start,
      end,
      durationMs,
      title: selected.kind === "multi" ? `Part ${index + 1}` : null
    });
  }

  const files = assetFiles.map(({sourcePath:id,path,size}) => ({id,path,size}));
  const linkedFiles = files.map(file => file.path);
  const totalSize = files.reduce((sum, item) => sum + item.size, 0);
  const coverRoot = path.join(libraryRoot, bookViewDirectory(book));
  const existingCover = await fs.readdir(coverRoot, { withFileTypes: true })
    .then((entries) => entries.find((entry) => entry.isFile() && [".jpg", ".jpeg", ".png"].includes(path.extname(entry.name).toLowerCase())))
    .catch(() => null);
  const wordCount =
    selected.mime === "application/epub+zip" && linkedFiles[0]
      ? await computeEpubWordCount(linkedFiles[0]).catch(() => null)
      : null;
  // Publish the container, files, and derived book metadata together. The
  // import identity reconciles a crash after commit but before step checkpoint.
  const { asset, dispatchId } = await activateVerified({
    batch: { scope:[itemId] },
    assertActive,
    // Only a new import needs live demand. Recovery above owns committed files.
    eligible: options.assertWanted,
    transaction: commit => repo.transaction(commit),
    bindings() {
      const source = repo.bookReleases.get(release.id);
      return publicationFiles([{ itemId, files, identity: JSON.stringify([
        source?.book_id, source?.media_type, source?.info_hash,
        options.manifestationId, options.sequenceInManifestation,
      ]) }]).bindings;
    },
    verify: async bindings => destinationResult(bindings,await physicalFileProof(files) !== null),
    unverified() { throw new Error("Book files changed before import"); },
    promote() {
      if (committed()) throw new Error("Another import committed during verification; retry to verify its files");
      const manifestationId =
        options.manifestationId ??
        repo.assets.addManifestation({
          bookId: book.id,
          kind: release.media_type === "ebook" ? "ebook" : "audio",
          language: inferLanguageFromReleaseTitles([release.title])
        }).id;
      const asset = repo.assets.addAsset({
        bookId: book.id,
        kind: selected.kind,
        mime: selected.mime,
        totalSize,
        durationMs: release.media_type === "audio" ? durationMsTotal : null,
        sourceReleaseId: release.id,
        manifestationId,
        sequenceInManifestation: options.sequenceInManifestation ?? undefined,
        importNote: options.importNote ?? null,
        importKey: options.importKey,
        producerJobId: options.producerJobId,
        files: assetFiles
      });
      if (existingCover) repo.catalog.updateBookMetadata(book.id, { coverPath: path.join(coverRoot, existingCover.name) });
      if (wordCount !== null) {
        repo.catalog.updateBookMetadata(book.id, { wordCount });
      }
      return { asset, dispatchId: finish() };
    },
  });

  await afterCommit(asset.id, dispatchId);

  return {
    assetId: asset.id,
    linkedFiles
  };
}

export async function ensurePathReadable(value: string): Promise<void> {
  await fs.access(value, constants.R_OK);
}

export async function inspectImportPath(basePath: string, libraryRoot?: string): Promise<ImportInspectionFile[]> {
  await ensurePathReadable(basePath);
  const stat = await fs.stat(basePath);
  const root = stat.isFile() ? path.dirname(basePath) : basePath;
  const discovered = await collectFiles(basePath, libraryRoot ? await prepareBookStorage(libraryRoot) : undefined);
  return discovered
    .sort((a, b) => a.sourcePath.localeCompare(b.sourcePath))
    .map((file) => ({
      sourcePath: file.sourcePath,
      relativePath: path.relative(root, file.sourcePath) || path.basename(file.sourcePath),
      ext: file.ext,
      size: file.size,
      mtimeMs: file.mtimeMs,
      supportedAudio: supportsAudio(file.ext),
      supportedEbook: supportsEbook(file.ext)
    }));
}
