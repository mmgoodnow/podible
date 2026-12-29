import { bookImport } from "@podible/books/files";
import { fileClaims, itemKey } from "@podible/engine/rules";
import { physicalFileProof } from "../media/file-inventory";
import { promises as fs } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { getDurationSeconds } from "../media/probe-cache";
import { computeEpubWordCount } from "./chapter-analysis";
import { readManagedObject, resolveManagedSource } from "../media/managed-object";
import { adoptBookContent, bookContentRoot, bookViewDirectory, prepareBookStorage } from "./book-storage";
import { readCanonicalDownload, resolveDownloadFile } from "../media/canonical-download";
import type { BookRow, MediaType, ReleaseRow } from "../app-types";

type Source = ReleaseRow | {id:null; book_id:number; media_type:MediaType; files:FileInfo[]};
export type FileInfo = {
  sourcePath: string;
  ext: string;
  size: number;
  mtimeMs: number;
};

export type ImportReleaseOptions = {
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

export async function collectFiles(basePath: string, contentRoot?: string): Promise<FileInfo[]> {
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

// Pin the original inode, generation,
// size and modification time, which survive adoption and interrupted retries.
export async function localFiles(paths:readonly string[], contentRoot?:string) {
  const files = [];
  const proof = [];
  for (const sourcePath of paths) {
    const original = await fs.lstat(sourcePath,{bigint:true});
    const stat = contentRoot && original.isSymbolicLink()
      ? await fs.lstat(resolveManagedSource(contentRoot,sourcePath,true),{bigint:true}) : original;
    if (!stat.isFile() || stat.size <= 0n) throw Error("Expected a nonempty local book file");
    proof.push([stat.dev,stat.ino,stat.birthtimeNs,stat.size,stat.mtimeNs].map(String));
    files.push({sourcePath,ext:path.extname(sourcePath).toLowerCase(),size:Number(stat.size),mtimeMs:Number(stat.mtimeMs)});
  }
  return {files,proof:JSON.stringify(proof)};
}

// Adoption is private. A crash here can leave reusable objects, never a
// visible asset or a completed release. Publication rechecks physical proof.
export async function prepareBookFiles(book: Pick<BookRow, "id" | "title" | "author" | "word_count">, release:Source,basePath:string,
  libraryRoot:string,options:ImportReleaseOptions) {
  const contentRoot=await prepareBookStorage(libraryRoot);
  const entry=await fs.lstat(basePath);
  if (entry.isSymbolicLink() && !options.localProof) throw new Error("Import source must not be a symlink");
  const baseStat = entry.isSymbolicLink() ? await fs.lstat(resolveManagedSource(contentRoot,basePath,true)) : entry;
  const local = options.localProof ? await localFiles(options.selectedPaths ?? [],contentRoot) : null;
  if (local && local.proof !== options.localProof) throw Error("Selected local book files changed");
  const discovered = release.id === null ? release.files : local?.files ??
    await collectFiles(basePath, contentRoot);
  const selectionRoot = baseStat.isFile() ? path.dirname(basePath) : basePath;
  const item = itemKey({ media: release.media_type, id: book.id });
  const key = (file: FileInfo) => path.resolve(file.sourcePath);
  const claim = fileClaims([item], discovered, key, { multipart: release.media_type === "audio" });
  const paths = new Set(options.selectedPaths?.map(name => path.resolve(selectionRoot, name)));
  const candidates = paths.size ? [...paths].map(name => {
    const file = claim.candidate(name);
    if (!file) throw new Error(`Selected path not found in source set: ${name}`);
    return file;
  }) : discovered;
  const selected = bookImport(release.media_type, candidates,
    !!options.selectedPaths?.length && options.selection !== "inventory");
  const [claimed] = claim.complete([{ itemId: item, fileIds: selected.files.map(key) }]);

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

  const localProof = release.id === null ? (await localFiles(claimed.files.map(file=>file.sourcePath),contentRoot)).proof : options.localProof;
  for (const [index, file] of claimed.files.entries()) {
    options.assertActive?.();
    const identity = createHash("sha256").update(JSON.stringify([
      release.id, index, file.sourcePath, file.size, file.mtimeMs
    ])).digest("hex");
    const source = localProof ? path.join(await fs.realpath(path.dirname(file.sourcePath)),path.basename(file.sourcePath))
      : await fs.realpath(file.sourcePath);
    const linkedPath = await adoptBookContent(libraryRoot, source, release.id === null ? "legacy:"+file.sourcePath : identity,options.assertActive);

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

export async function verifyBookFiles(files: { path: string; size: number }[], prepared: Awaited<ReturnType<typeof prepareBookFiles>> | null) {
  if (!files.length || await physicalFileProof(files) === null) return false;
  if (!prepared?.localProof) return true;
  // A reflink has its own inode. Verify both the sealed result and the
  // ordered selection that authorized it, even after a partial replay.
  const root=bookContentRoot(prepared.libraryRoot);
  const originals=prepared.files.map(file=>{
    const record=readManagedObject(root,file.path,{sizeBytes:file.size});
    if (record?.presence!=="present" || record.source!==file.id) throw Error("Local adoption changed");
    return record.source;
  });
  return (await localFiles(originals,root)).proof===prepared.localProof;
}
