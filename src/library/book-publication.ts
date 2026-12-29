import path from "node:path";
import { promises as fs } from "node:fs";
import { readManagedObject, resolveManagedSource } from "../media/managed-object";
import { adoptBookContent, bookContentRoot, reconcileBookView, type BookStorageRepo } from "./book-storage";

export type StorageAdoption = BookStorageRepo & {
  assets: { relocateAssetFile(id: number, previousPath: string, canonicalPath: string): void };
};

/** Adoption is regular maintenance, not a deployment-specific filesystem migration. */
export async function reconcileBookStorage(
  repo: StorageAdoption,
  libraryRoot: string,
  assertActive: () => void = () => {},
  bookId?: number,
) {
  const books = repo.catalog.listAllBooks().filter((book) => bookId === undefined || book.id === bookId);
  const hasFiles = books.some((book) => repo.assets.listAssetsByBook(book.id).some((asset) => repo.assets.getAssetFiles(asset.id).length));
  if (!hasFiles && !(await fs.lstat(path.join(libraryRoot, ".podible", "content", ".podible-content.json")).catch((error) => {
    if (error.code === "ENOENT") return null;
    throw error;
  }))) return { adopted: 0, failures: [], view: { linked: 0, removed: 0, unchanged: 0 } };
  const configuredRoot = path.resolve(libraryRoot);
  await fs.mkdir(libraryRoot, { recursive: true });
  libraryRoot = await fs.realpath(libraryRoot);
  const contentRoot = bookContentRoot(libraryRoot);
  const failures: Array<{ fileId: number; error: string }> = [];
  let adopted = 0;
  for (const book of books) {
    for (const asset of repo.assets.listAssetsByBook(book.id)) {
      for (const file of repo.assets.getAssetFiles(asset.id)) {
        if (file.path.startsWith(contentRoot + path.sep)) continue;
        try {
          assertActive();
          const relative = path.relative(configuredRoot, file.path);
          const sourcePath = relative && relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative)
            ? path.join(libraryRoot, relative) : file.path;
          const original = await fs.lstat(sourcePath);
          const source = original.isSymbolicLink()
            ? await fs.lstat(resolveManagedSource(contentRoot,sourcePath,true)) : original;
          if (!source.isFile() || source.size !== file.size)
            throw new Error("Legacy book file is missing, changed, or not a regular file");
          const canonicalPath = await adoptBookContent(configuredRoot, sourcePath, `legacy:${file.path}`, assertActive);
          const record = readManagedObject(contentRoot,canonicalPath,{source:sourcePath,sizeBytes:file.size});
          const current = record?.original ?? record;
          if (record?.presence!=="present" || current?.dev!==String(source.dev) || current.ino!==String(source.ino))
            throw new Error("Book file changed during canonical adoption");
          assertActive();
          repo.assets.relocateAssetFile(file.id, file.path, canonicalPath);
          adopted++;
        } catch (error) {
          // Cancellation/fencing errors must not turn into successful maintenance.
          assertActive();
          failures.push({ fileId: file.id, error: (error as Error).message });
        }
      }
    }
  }
  assertActive();
  const view = await reconcileBookView(repo, configuredRoot, assertActive);
  return { adopted, failures, view };
}
