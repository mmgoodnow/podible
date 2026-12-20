import { bookFamily } from "@podible/books/family";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { preferredBookFiles, supportsAudio, supportsEbook } from "@podible/books/files";
import { fileClaims } from "@podible/engine/rules";
import { activateVerified, prepareActivation, publicationFiles } from "@podible/engine/activation";
import { physicalFileProof } from "../media/file-inventory";
import { constants, promises as fs } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";

import { getDurationSeconds } from "../media/probe-cache";
import { computeEpubWordCount } from "./chapter-analysis";
import { inferLanguageFromReleaseTitles } from "@podible/policy/language";
import { type BookStorageRepo, adoptBookContent, bookViewDirectory, reconcileBookView, prepareBookStorage } from "./book-storage";
import { readCanonicalDownload, resolveDownloadFile } from "../media/canonical-download";
import { approvedCopies } from "../media/reuse-dispatch";

import type { Access } from "../runtime/store-ports";
import type { MediaType, ReleaseRow } from "../app-types";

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

type Source = ReleaseRow | {id:null; book_id:number; media_type:MediaType; files:FileInfo[]};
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
  localProof?: string;
  selection?: "inventory" | "parts";
  manifestationId?: number | null;
  allocateEdition?: () => number;
  sequenceInManifestation?: number | null;
  importNote?: string | null;
  importKey?: string;
  producerJobId?: number;
  producerPart?: number;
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

// Creating a hard link changes ctime. Pin the original inode, generation,
// size and modification time, which survive adoption and interrupted retries.
async function localFiles(paths:readonly string[]) {
  const files = [];
  const proof = [];
  for (const sourcePath of paths) {
    const stat = await fs.lstat(sourcePath,{bigint:true});
    if (!stat.isFile() || stat.size <= 0n) throw Error("Expected a nonempty local book file");
    proof.push([stat.dev,stat.ino,stat.birthtimeNs,stat.size,stat.mtimeNs].map(String));
    files.push({sourcePath,ext:path.extname(sourcePath).toLowerCase(),size:Number(stat.size),mtimeMs:Number(stat.mtimeMs)});
  }
  return {files,proof:JSON.stringify(proof)};
}

export async function manualBookSource(root:string, media:MediaType, selected?:string[]) {
  const basePath = path.resolve(root);
  const base = await fs.lstat(basePath);
  if (!base.isDirectory() && !base.isFile()) throw Error("Invalid manual import root");
  const parent = base.isDirectory() ? basePath : path.dirname(basePath);
  const selectedPaths = selected?.length ? selected.map(name=>path.resolve(parent,name))
    : preferredBookFiles(await collectFiles(basePath),media).files.map(file=>file.sourcePath);
  if (!selectedPaths.length || new Set(selectedPaths).size !== selectedPaths.length)
    throw Error("Missing or duplicate local book files");
  const real = await fs.realpath(parent);
  for (const file of selectedPaths) {
    const relative = path.relative(parent,file);
    if (!relative || relative === ".." || relative.startsWith(".."+path.sep) || (base.isFile() && file !== basePath) ||
        await fs.realpath(path.dirname(file)) !== path.dirname(path.join(real,relative)))
      throw Error("Selected file is not inside the import source");
  }
  const {proof:localProof} = await localFiles(selectedPaths);
  return {basePath,selectedPaths,localProof};
}

export function manualSourceHash(bookId:number, media:MediaType, key:string,
  {basePath,selectedPaths,localProof}:Awaited<ReturnType<typeof manualBookSource>>) {
  return createHash("sha1").update(JSON.stringify([bookId,media,key,basePath,selectedPaths,localProof])).digest("hex");
}

type ImportRepo = {
    bookReleases: Pick<Access<"bookReleases">["bookReleases"], "get" | "setStatus">;
    assets: Pick<Access<"assets">["assets"], "getAssetFiles" | "findAssetByImportKey" | "findAssetByProducer" | "addManifestation" | "addAsset" | "promoteLocal" | "hasAssetFilePath">;
    catalog: Pick<Access<"catalog">["catalog"], "updateBookMetadata">;
  } & BookStorageRepo & Parameters<typeof approvedCopies>[0];
type PreparedImport = Awaited<ReturnType<typeof prepareBookImport>>;

// Adoption is private. A crash here can leave reusable objects, never a
// visible asset or a completed release. Publication rechecks physical proof.
export async function prepareBookImport(repo:ImportRepo,release:Source,basePath:string,
  libraryRoot:string,options:ImportReleaseOptions) {
  const book = repo.catalog.getBookRow(release.book_id);
  if (!book) throw Error("Missing book during import");
  const baseStat = await fs.stat(basePath);
  if ((await fs.lstat(basePath)).isSymbolicLink()) throw new Error("Import source must not be a symlink");
  const local = options.localProof ? await localFiles(options.selectedPaths ?? []) : null;
  if (local && local.proof !== options.localProof) throw Error("Selected local book files changed");
  const discovered = release.id === null ? release.files : local?.files ??
    await collectFiles(basePath, await prepareBookStorage(libraryRoot));
  const selectionRoot = baseStat.isFile() ? path.dirname(basePath) : basePath;
  const scope = bookFamily.catalog(book.id,[release.media_type]);
  const item = scope.items[0]!.id;
  const key = (file: FileInfo) => path.resolve(file.sourcePath);
  const claim = fileClaims([item], discovered, key, { multipart: release.media_type === "audio" });
  const paths = new Set(options.selectedPaths?.map(name => path.resolve(selectionRoot, name)));
  const candidates = paths.size ? [...paths].map(name => {
    const file = claim.candidate(name);
    if (!file) throw new Error(`Selected path not found in source set: ${name}`);
    return file;
  }) : discovered;
  const assignments = bookFamily.coverage(scope,candidates.map(file=>({
    id:key(file),path:file.sourcePath,sizeBytes:file.size,
  })),{explicit:!!options.selectedPaths?.length && options.selection!=="inventory"});
  const [claimed] = claim.complete(assignments);
  const selected = assignments[0]!;

  let cursor = 0;
  let durationMsTotal = 0;

  const assetFiles: Array<{
    path: string;
    sourcePath: string;
    size: number;
    start: number;
    end: number;
    durationMs: number;
    identityPath?: string;
    title?: string | null;
  }> = [];

  const localProof = release.id === null ? (await localFiles(claimed.files.map(file=>file.sourcePath))).proof : options.localProof;
  for (const [index, file] of claimed.files.entries()) {
    options.assertActive?.();
    const identity = createHash("sha256").update(JSON.stringify([
      release.id, index, file.sourcePath, file.size, file.mtimeMs
    ])).digest("hex");
    const source = localProof ? path.join(await fs.realpath(path.dirname(file.sourcePath)),path.basename(file.sourcePath))
      : await fs.realpath(file.sourcePath);
    const linkedPath = await adoptBookContent(libraryRoot, source, release.id === null ? "legacy:"+file.sourcePath : identity);

    const durationSeconds = release.media_type === "audio" ? (getDurationSeconds(linkedPath, file.mtimeMs) ?? 0) : 0;
    const durationMs = Math.max(0, Math.round(durationSeconds * 1000));
    const start = cursor;
    const end = Math.max(start, start + file.size - 1);
    cursor += file.size;
    durationMsTotal += durationMs;

    assetFiles.push({
      path: linkedPath,
      sourcePath: file.sourcePath,
      identityPath: release.id === null ? file.sourcePath : undefined,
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
  const existingCover = localProof ? null : await fs.readdir(coverRoot, { withFileTypes: true })
    .then((entries) => entries.find((entry) => entry.isFile() && [".jpg", ".jpeg", ".png"].includes(path.extname(entry.name).toLowerCase())))
    .catch(() => null);
  const wordCount =
    selected.mime === "application/epub+zip" && linkedFiles[0] && (release.id !== null || book.word_count == null)
      ? await computeEpubWordCount(linkedFiles[0]).catch(() => null)
      : null;
  return {release,libraryRoot,options,selected,assetFiles,files,linkedFiles,totalSize,durationMsTotal,
    existingCover,coverRoot,wordCount,localProof};
}

/**
 * Build one asset from downloader output and attach it to the release's book.
 * Source bytes are never moved; view failure can be retried after DB publication.
 */
export async function importReleaseFromPath(
  repo: ImportRepo,
  release: Source,
  basePath: string | PreparedImport | null,
  libraryRoot: string,
  options: ImportReleaseOptions = {}
): Promise<ImportResult> {
  const book = repo.catalog.getBookRow(release.book_id);
  if (!book) {
    throw new Error(`Book ${release.book_id} not found`);
  }
  if (options.localProof && !options.producerJobId) throw Error("Missing manual import writer");
  const assertActive = options.assertActive ?? (() => {});
  const committed = () => {
    const asset = options.producerJobId !== undefined ? repo.assets.findAssetByProducer(options.producerJobId,options.producerPart)
      : options.importKey ? repo.assets.findAssetByImportKey(options.importKey) : null;
    if (asset && (!asset.manifestation_id || asset.book_id !== release.book_id || asset.source_release_id !== release.id ||
      (options.manifestationId != null && asset.manifestation_id !== options.manifestationId) ||
      (options.sequenceInManifestation != null && asset.sequence_in_manifestation !== options.sequenceInManifestation)))
      throw new Error("Import replay belongs to another book or release");
    return asset;
  };
  const finish = () => {
    assertActive();
    if (release.id === null) return;
    const current = repo.bookReleases.get(release.id);
    if (!current || current.book_id !== book.id || current.media_type !== release.media_type || current.info_hash !== release.info_hash ||
        (current.status === "failed" && (release.status !== "failed" || !options.canResumeFailed?.())))
      throw new Error("Book release changed during import");
    if (current.status !== "imported") repo.bookReleases.setStatus(current.id, "imported");
    if (!options.localProof) return approvedCopies(repo,{scope:{media:release.media_type,targetId:book.id},acquisitionId:release.id});
  };
  const afterCommit = async (assetId: number, copies: ReturnType<typeof finish>) => {
    try {
      await reconcileBookView(repo, libraryRoot, assertActive, assetId);
    } catch (error) {
      assertActive();
      if (!options.onViewFailure) throw error;
      options.onViewFailure();
    }
    assertActive();
    copies?.dispatch();
  };
  const itemId = `${release.media_type}:${book.id}`;
  const existing = committed();
  if (!existing && !basePath) throw new Error("Missing committed import");
  const prepared = existing ? null : typeof basePath === "string"
    ? await prepareBookImport(repo,release,basePath,libraryRoot,options) : basePath;
  if (prepared && (prepared.release !== release || prepared.libraryRoot !== libraryRoot || prepared.options !== options))
    throw new Error("Book import changed after inspection");
  const read = () => {
    if (existing) {
      const asset = committed();
      if (asset?.id !== existing.id) throw new Error("Import changed during recovery");
      return publicationFiles([{itemId,identity:JSON.stringify(asset),files:repo.assets.getAssetFiles(asset.id)}]);
    }
    const source = release.id === null ? null : repo.bookReleases.get(release.id);
    return publicationFiles([{itemId,files:prepared!.files,identity:JSON.stringify([
      source?.book_id,source?.media_type,source?.info_hash,options.manifestationId,options.sequenceInManifestation,
    ])}]);
  };
  const selection = read();
  const verify = async()=>selection.files.length>0 &&
    (!existing || selection.files.reduce((sum,file)=>sum+file.size,0)===existing.total_size) &&
    await physicalFileProof(selection.files)!==null &&
    (!prepared?.localProof || (await localFiles(prepared.linkedFiles)).proof === prepared.localProof);
  const unavailable = () => { throw new Error(existing ? "Committed import files are unavailable" : "Book files changed before import"); };
  const attach = (verified:string[]) => {
    if (existing) return {asset:existing,copies:finish()};
    const {selected,assetFiles,totalSize,durationMsTotal,existingCover,coverRoot,wordCount} = prepared!;
    if (committed()) throw new Error("Another import committed during verification; retry to verify its files");
    if (release.id === null && assetFiles.some(file => repo.assets.hasAssetFilePath(file.sourcePath)))
      throw Error("Scanned files changed ownership during publication");
    const destination = options.manifestationId ?? options.allocateEdition?.();
    const initial = destination == null ? repo.assets.addManifestation({
      bookId:book.id, kind:release.media_type, preferredScore:PENDING_EDITION_SCORE,
      language:release.id === null ? null : inferLanguageFromReleaseTitles([release.title]),
    }) : null;
    const asset = repo.assets.addAsset({
      bookId: book.id,
      kind: selected.kind,
      mime: selected.mime,
      totalSize,
      durationMs: release.media_type === "audio" ? durationMsTotal : null,
      sourceReleaseId: release.id,
      manifestationId: destination ?? initial!.id,
      sequenceInManifestation: options.sequenceInManifestation ?? undefined,
      importNote: options.importNote ?? null,
      importKey: options.importKey,
      producerJobId: options.producerJobId,
      producerPart: options.producerPart,
      files: assetFiles
    });
    if (existingCover) repo.catalog.updateBookMetadata(book.id, { coverPath: path.join(coverRoot, existingCover.name) });
    const copies = finish();
    const published = !initial || repo.assets.promoteLocal(initial,verified,options.localProof ? options.producerJobId : undefined);
    if (published && wordCount !== null) repo.catalog.updateBookMetadata(book.id, { wordCount });
    return { asset, copies };
  };
  const attachment = {
    batch:{scope:[itemId]}, assertActive, initial:selection.bindings, bindings:()=>read().bindings,
    eligible:existing ? undefined : options.assertWanted,
    changed:existing ? ()=>{ throw new Error("Import changed during recovery"); } : undefined,
    verify,unverified:unavailable,promote:attach,
  };
  // An ordered input must survive inspection before attachment. Only the
  // complete edition goes through activation, never its individual parts.
  const result = options.allocateEdition || options.manifestationId != null
    ? repo.transaction(await prepareActivation(attachment))
    : await activateVerified({...attachment,transaction:commit=>repo.transaction(commit)});
  const {asset,copies} = result;
  assertActive();
  if (release.id !== null) await afterCommit(asset.id,copies);
  assertActive();

  return {assetId:asset.id,linkedFiles:prepared?.linkedFiles ?? selection.files.map(file=>file.path)};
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
