import { segment } from "@podible/books/files";
import { createHash } from "node:crypto";
import { constants, promises as fs } from "node:fs";
import path from "node:path";
import { withKeyedMutex } from "../runtime/keyed-mutex";
import { finalizedCanonicalObject } from "../media/canonical-download";
import { adoptedFilePath } from "../media/storage-paths";
import { adoptManagedObject, readManagedObject, resolveManagedSource } from "../media/managed-object";
import { z } from "zod";
import {
  initializeManagedContent,
  reconcileLibraryView,
  type LibraryViewEntry,
  type ManagedViewEntry,
} from "../media/library-view";

type ViewFile = {
  id: number;
  path: string;
  size: number;
  source_path?: string | null;
  identity_path?: string | null;
  start?: number;
};
export type BookStorageRepo = {
  catalog: { listAllBooks(): readonly { id: number; title: string; author: string }[] };
  assets: {
    listAssetsByBook(bookId: number): readonly {
      id: number;
      manifestation_id: number | null;
    }[];
    getAssetFiles(assetId: number): readonly ViewFile[];
  };
};

const markerName = ".podible-content.json";
const markerSchema = z.object({ id: z.string().uuid() });
const roots = new Map<string, string>();
const owners = new Map<string, string>();

async function serialized<T>(key: string, action: () => Promise<T>): Promise<T> {
  return withKeyedMutex(key.startsWith("view:")
    ? { kind: "publication", key: path.resolve(key.slice(5)) }
    : { kind: "storage", key }, action);
}

async function lstat(file: string) {
  try {
    return await fs.lstat(file);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw error;
  }
}

async function directory(directoryPath: string) {
  let created = false;
  try {
    await fs.mkdir(directoryPath);
    created = true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
  }
  const info = await fs.lstat(directoryPath);
  if (!info.isDirectory() || (await fs.realpath(directoryPath)) !== directoryPath)
    throw new Error(`Managed book directory traverses a symlink: ${directoryPath}`);
  if (created) await syncDirectory(path.dirname(directoryPath));
}

async function readRecord(file: string): Promise<unknown> {
  const handle = await fs.open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    if (!(await handle.stat()).isFile()) throw new Error(`Invalid ownership record: ${file}`);
    return JSON.parse(await handle.readFile("utf8"));
  } finally {
    await handle.close();
  }
}

async function syncDirectory(directoryPath: string) {
  const handle = await fs.open(directoryPath, "r");
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

async function assertOwner(contentRoot: string) {
  if ((await fs.realpath(contentRoot)) !== contentRoot)
    throw new Error("Book content root traverses a symlink");
  const { id } = markerSchema.parse(await readRecord(path.join(contentRoot, markerName)));
  const expected = owners.get(contentRoot);
  if (expected && expected !== id) throw new Error("Book content ownership marker changed");
  return id;
}

/** Pure path derivation; async preparation resolves and remembers library-root aliases. */
export function bookContentRoot(libraryRoot: string): string {
  const resolved = path.resolve(libraryRoot);
  return path.join(roots.get(resolved) ?? resolved, ".podible", "content");
}

/** Returns the real content root. Only the configured library root may be an alias. */
export async function prepareBookStorage(libraryRoot: string): Promise<string> {
  const requested = path.resolve(libraryRoot);
  await fs.mkdir(requested, { recursive: true });
  const realRoot = await fs.realpath(requested);
  if (roots.has(requested) && roots.get(requested) !== realRoot)
    throw new Error("Book library root alias changed");
  const contentRoot = path.join(realRoot, ".podible", "content");
  await serialized(`prepare:${contentRoot}`, async () => {
    await directory(path.join(realRoot, ".podible"));
    await directory(contentRoot);
    if (owners.has(contentRoot)) {
      await assertOwner(contentRoot);
    } else {
      // initializeManagedContent refuses to take ownership of a nonempty foreign tree.
      await initializeManagedContent(contentRoot);
      const id = await assertOwner(contentRoot);
      owners.set(contentRoot, id);
      await syncDirectory(contentRoot);
    }
    await syncDirectory(path.dirname(contentRoot));
  });
  roots.set(requested, realRoot);
  roots.set(realRoot, realRoot);
  return contentRoot;
}

// Retirement can verify an existing library, never initialize or repair it.
export async function assertBookObjects(libraryRoot: string, files: readonly string[]) {
  const root = path.join(await fs.realpath(libraryRoot), ".podible", "content");
  const owner = await assertOwner(root);
  for (const file of files) {
    if (!adoptedFilePath.test(path.relative(root,file)) || path.resolve(file)!==file ||
        await fs.realpath(path.dirname(file))!==path.dirname(file)) throw Error("Unmanaged book destination");
    if (readManagedObject(root,file,{contentOwner:owner})?.presence!=="present") throw Error("Canonical book content identity changed");
  }
  return owner;
}

/** Verified downloads become read-only managed objects. External imports
 * can only be isolated with a reflink and keep their original files. */
export async function adoptBookContent(libraryRoot: string, sourcePath: string, stableKey?: string, check:()=>void=()=>{}): Promise<string> {
  if (stableKey !== undefined && (typeof stableKey !== "string" || !stableKey.length))
    throw new Error("Book content stable key must be a nonempty string");
  const contentRoot = await prepareBookStorage(libraryRoot);
  const source = path.resolve(sourcePath);
  if (await finalizedCanonicalObject(contentRoot, source)) return source;
  if (await fs.realpath(path.dirname(source)) !== path.dirname(source))
    throw Error("Book source must be a canonical regular file without symlink traversal");
  // A concurrent adoption can exchange the source for its link after
  // this read. Carry the original inode through the serialized claim.
  const entry=await fs.lstat(source,{bigint:true});
  const before=entry.isSymbolicLink()
    ? await fs.lstat(resolveManagedSource(contentRoot,source,true),{bigint:true}) : entry;
  if (!before.isFile()) throw Error("Book source must be a regular file");
  const marker = await fs.lstat(path.join(contentRoot, markerName), { bigint: true });
  if (marker.dev === before.dev && marker.ino === before.ino) throw Error("Cannot adopt a book ownership marker");
  if (source.startsWith(contentRoot+path.sep)) {
    if (!adoptedFilePath.test(path.relative(contentRoot,source)) ||
        readManagedObject(contentRoot,source)?.presence!=="present") throw Error("Source is not owned canonical book content");
    return source;
  }
  const key = createHash("sha256").update(stableKey === undefined
    ? `inode\0${before.dev}:${before.ino}:${before.birthtimeNs}`
    : `key\0${stableKey}`).digest("hex");
  return serialized(`object:${contentRoot}:${key}`, async () => {
    await assertOwner(contentRoot);
    const extension = path.extname(source).toLowerCase();
    const name = "content"+(/^\.[a-z0-9]{1,16}$/.test(extension) ? extension : "");
    const relativePath = path.join("files",key.slice(0,2),key,name);
    return adoptManagedObject({contentRoot,source,id:key,relativePath,sizeBytes:Number(before.size),check,external:true,
      expected:{dev:String(before.dev),ino:String(before.ino),size:String(before.size),mtimeNs:String(before.mtimeNs)}});
  });
}

export function bookViewDirectory(book: { id: number; title: string; author: string }): string {
  return segment(book.author, "Unknown") + "/" + segment(book.title, "book-" + book.id);
}

function canonicalFile(file: ViewFile, contentRoot: string): boolean {
  if (!path.isAbsolute(file.path) || path.resolve(file.path) !== file.path) return false;
  const relative = path.relative(contentRoot, file.path);
  return !!relative && !relative.startsWith(`..${path.sep}`) && relative !== ".." && !path.isAbsolute(relative)
    && relative.split(path.sep).every((part) => !part.startsWith(".podible"));
}

function comparePath(a: LibraryViewEntry, b: LibraryViewEntry) {
  return a.relativePath < b.relativePath ? -1 : a.relativePath > b.relativePath ? 1 : 0;
}

/** No filesystem reads or repo writes; legacy paths are not presentation targets. */
export function bookViewEntries(repo: BookStorageRepo, libraryRoot: string): ManagedViewEntry[] {
  const contentRoot = bookContentRoot(libraryRoot);
  const entries: ManagedViewEntry[] = [];
  for (const book of repo.catalog.listAllBooks()) {
    const folder = bookViewDirectory(book);
    for (const asset of repo.assets.listAssetsByBook(book.id)) {
      const files = [...repo.assets.getAssetFiles(asset.id)].sort((a, b) => (a.start ?? 0) - (b.start ?? 0) || a.id - b.id);
      for (const [index, file] of files.entries()) {
        if (!canonicalFile(file, contentRoot)) continue;
        const original = path.basename(file.identity_path || file.source_path || file.path);
        const extension = path.extname(original) || path.extname(file.path);
        const safeExtension = /^\.[a-zA-Z0-9]{1,16}$/.test(extension) ? extension.toLowerCase() : "";
        const stem = files.length > 1
          ? `${String(index + 1).padStart(Math.max(3, String(files.length).length), "0")} - ${segment(path.basename(original, path.extname(original)), "Part")}`
          : segment(book.title, `book-${book.id}`);
        entries.push({ relativePath: `${folder}/${stem} [m${asset.manifestation_id ?? 0}-a${asset.id}]${safeExtension}`,
          contentPath: file.path, sizeBytes: file.size });
      }
    }
  }
  return entries.sort(comparePath);
}

function regularFilesToAdopt(repo: BookStorageRepo, libraryRoot: string): LibraryViewEntry[] {
  const contentRoot = bookContentRoot(libraryRoot);
  const entries = new Map<string, LibraryViewEntry>();
  const aliases = [...roots.entries()].sort(([a], [b]) => b.length - a.length);
  for (const book of repo.catalog.listAllBooks()) {
    for (const asset of repo.assets.listAssetsByBook(book.id)) {
      for (const file of repo.assets.getAssetFiles(asset.id)) {
        if (!canonicalFile(file, contentRoot) || !file.identity_path || !path.isAbsolute(file.identity_path)) continue;
        let original = path.resolve(file.identity_path);
        // Translate only roots explicitly resolved during preparation, never arbitrary symlinks.
        for (const [alias, realRoot] of aliases) {
          if (original.startsWith(`${alias}${path.sep}`)) {
            original = path.join(realRoot, path.relative(alias, original));
            break;
          }
        }
        const relative = path.relative(libraryRoot, original);
        if (!relative || original === file.path || relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)
          || relative.includes("\\") || relative.includes("\0") || relative.split(path.sep).some((part) => part.startsWith(".podible"))) continue;
        // A recorded source is already a projection or a retained external
        // original. Only old inode-identical entries need conversion.
        const record = readManagedObject(contentRoot,file.path);
        if (record?.source===original) continue;
        const collisionKey = relative.normalize("NFC").toLowerCase();
        const previous = entries.get(collisionKey);
        if (previous && previous.contentPath !== file.path) throw new Error(`Conflicting legacy book identity: ${relative}`);
        entries.set(collisionKey, { relativePath: relative, contentPath: file.path });
      }
    }
  }
  return [...entries.values()].sort(comparePath);
}

export async function reconcileBookView(repo: BookStorageRepo, libraryRoot: string, assertActive: () => void = () => {},
  publication?: number) {
  assertActive();
  const contentRoot = await prepareBookStorage(libraryRoot);
  const viewRoot = path.dirname(path.dirname(contentRoot));
  return serialized(`view:${viewRoot}`, async () => {
    assertActive();
    const entries = bookViewEntries(repo, viewRoot);
    // As with video, inspect this publication and all changes. A retained
    // volume outside this import is not evidence for or against this file.
    const paths = publication === undefined ? undefined : new Set(repo.assets.getAssetFiles(publication).map(file => file.path));
    const input: Parameters<typeof reconcileLibraryView>[0] = {
      contentRoot,
      viewRoot,
      entries,
      recheckUnchangedPaths: paths && new Set(entries.filter(entry => paths.has(entry.contentPath)).map(entry => entry.relativePath)),
      adoptRegularFiles: regularFilesToAdopt(repo, viewRoot),
      assertActive,
      onLinkApplied: assertActive,
    };
    return reconcileLibraryView(input);
  });
}
