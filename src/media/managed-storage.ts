import path from "node:path";
import { realpath } from "node:fs/promises";
import { managedRoots, type RootId, type StorageRoots } from "./managed-roots";

export function managedPaths(id: RootId, root: string) {
  const library = managedRoots[id].layout === "library";
  const base = library ? path.join(root, ".podible") : root;
  return { contentRoot: path.join(base, library ? "content" : "objects"), downloadRoot: path.join(base, "downloads") };
}

// Books historically allow a symlink to the library. Object stores must keep
// the configured path so the caller can reject a symlink during validation.
export async function storagePaths(settings: StorageRoots, id: RootId) {
  const profile = managedRoots[id];
  const root = profile.storageRoot(settings);
  return managedPaths(id, profile.layout === "library" ? await realpath(root) : root);
}
