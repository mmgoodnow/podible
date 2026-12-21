import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { preferredBookFiles, supportsAudio, supportsEbook } from "@podible/books/files";
import { activateVerified, prepareActivation, publicationFiles } from "@podible/engine/activation";
import { constants, promises as fs } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";

import { inferLanguageFromReleaseTitles } from "@podible/policy/language";
import type { BookAssets } from "./book-assets";
import type { BookReleases } from "./book-releases";
import type { BookCatalog } from "./book-catalog";
import type { SyncTransactionCallback } from "../db-transaction";
import { prepareBookStorage } from "./book-storage";

import { collectFiles, localFiles, prepareBookFiles, verifyBookFiles, type ImportReleaseOptions } from "./book-import-files";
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

export type ImportInspectionFile = {
  sourcePath: string;
  relativePath: string;
  ext: string;
  size: number;
  mtimeMs: number;
  supportedAudio: boolean;
  supportedEbook: boolean;
};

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

type Destination = {catalog: Pick<BookCatalog,"getBookRow">};
type ImportRepo = Destination & {
  transaction<T>(action:SyncTransactionCallback<T>):T;
  bookReleases: Pick<BookReleases,"get">;
  assets: Pick<BookAssets,"getAssetFiles" | "addManifestation" | "addAsset" | "promoteLocal">;
  publishedAsset(options:Pick<ImportReleaseOptions,"producerJobId" | "producerPart" | "importKey">):ReturnType<BookAssets["findAssetByProducer"]>;
  updateMetadata(change:{coverPath:string} | {wordCount:number}):void;
  imported(releaseId:number):void;
  approveCopies(releaseId:number):void;
  reconcileView(assetId:number):Promise<void>;
};
type PreparedImport = Awaited<ReturnType<typeof prepareBookImport>>;

export async function prepareBookImport(repo:Destination,release:ReleaseRow,basePath:string,
  libraryRoot:string,options:ImportReleaseOptions) {
  const book = repo.catalog.getBookRow(release.book_id);
  if (!book) throw Error("Missing book during import");
  return prepareBookFiles(book,release,basePath,libraryRoot,options);
}

/**
 * Build one asset from downloader output and attach it to the release's book.
 * Source bytes are never moved; view failure can be retried after DB publication.
 */
export async function importReleaseFromPath(
  repo: ImportRepo,
  release: ReleaseRow,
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
    const asset = repo.publishedAsset(options);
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
    if (current.status !== "imported") repo.imported(current.id);
    if (!options.localProof) repo.approveCopies(release.id);
  };
  const afterCommit = async (assetId: number) => {
    try {
      await repo.reconcileView(assetId);
    } catch (error) {
      assertActive();
      if (!options.onViewFailure) throw error;
      options.onViewFailure();
    }
    assertActive();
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
    const source = repo.bookReleases.get(release.id);
    return publicationFiles([{itemId,files:prepared!.files,identity:JSON.stringify([
      source?.book_id,source?.media_type,source?.info_hash,options.manifestationId,options.sequenceInManifestation,
    ])}]);
  };
  const selection = read();
  const verify = async()=> (!existing || selection.files.reduce((sum,file)=>sum+file.size,0)===existing.total_size) &&
    await verifyBookFiles(selection.files,prepared);
  const unavailable = () => { throw new Error(existing ? "Committed import files are unavailable" : "Book files changed before import"); };
  const attach = (verified:string[]) => {
    if (existing) { finish(); return existing; }
    const {selected,assetFiles,totalSize,durationMsTotal,existingCover,coverRoot,wordCount} = prepared!;
    if (committed()) throw new Error("Another import committed during verification; retry to verify its files");
    const destination = options.manifestationId ?? options.allocateEdition?.();
    const initial = destination == null ? repo.assets.addManifestation({
      bookId:book.id, kind:release.media_type, preferredScore:PENDING_EDITION_SCORE,
      language:inferLanguageFromReleaseTitles([release.title]),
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
    if (existingCover) repo.updateMetadata({ coverPath: path.join(coverRoot, existingCover.name) });
    finish();
    const published = !initial || repo.assets.promoteLocal(initial,verified,options.localProof ? options.producerJobId : undefined);
    if (published && wordCount !== null) repo.updateMetadata({ wordCount });
    return asset;
  };
  const attachment = {
    batch:{scope:[itemId]}, assertActive, initial:selection.bindings, bindings:()=>read().bindings,
    eligible:existing ? undefined : options.assertWanted,
    changed:existing ? ()=>{ throw new Error("Import changed during recovery"); } : undefined,
    verify,unverified:unavailable,promote:attach,
  };
  // An ordered input must survive inspection before attachment. Only the
  // complete edition goes through activation, never its individual parts.
  const asset = options.allocateEdition || options.manifestationId != null
    ? repo.transaction(await prepareActivation(attachment))
    : await activateVerified({...attachment,transaction:commit=>repo.transaction(commit)});
  assertActive();
  await afterCommit(asset.id);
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
