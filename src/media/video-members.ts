import { promises as fs } from "node:fs";
import path from "node:path";
import { readCanonicalDownload, resolveDownloadMembers } from "./canonical-download";

type FileIdentity = { mtimeMs: number; ctimeMs: number; device: number; inode: number };

export class ChangedVideoSource extends Error {}

/** Check the whole mapping, including sidecars, before probing any playable member. */
export async function inspectVideoMembers(input: {
  managedRoot: string;
  sourceRoot: string;
  files: readonly { index: number; path: string }[];
  manifest: readonly { path: string; size: number; identity?: FileIdentity }[];
}) {
  const { managedRoot, sourceRoot, files, manifest } = input;
  const root = path.resolve(managedRoot, "downloads");
  if (!sourceRoot.startsWith(root + path.sep) || await fs.realpath(root) !== root || await fs.realpath(sourceRoot) !== sourceRoot)
    throw new Error("Video source layout is not canonical");
  if (files.length !== manifest.length || new Set(files.map(file => file.index)).size !== manifest.length)
    throw new Error("Video client file manifest changed");
  const contentRoot = path.join(managedRoot, "objects");
  const reservation = await readCanonicalDownload(contentRoot, sourceRoot);
  const resolve = resolveDownloadMembers(contentRoot, sourceRoot, reservation);
  const identities: FileIdentity[] = [];
  for (const file of files) {
    const expected = manifest[file.index];
    if (!Number.isInteger(file.index) || !expected || path.resolve(file.path) !== path.resolve(sourceRoot, expected.path) ||
      !path.resolve(file.path).startsWith(sourceRoot + path.sep))
      throw new Error("Client file mapping escaped its layout");
    const resolved = await resolve(file.path, expected.size);
    const stat = await fs.lstat(resolved.path);
    if (!stat.isFile() || stat.size !== expected.size || BigInt(stat.dev) !== resolved.stat.dev || BigInt(stat.ino) !== resolved.stat.ino)
      throw new Error("Completed video file changed during verification");
    const current = { mtimeMs: stat.mtimeMs, ctimeMs: stat.ctimeMs, device: stat.dev, inode: stat.ino };
    const prior = expected.identity;
    if (prior && (prior.mtimeMs !== current.mtimeMs || prior.ctimeMs !== current.ctimeMs ||
      prior.device !== current.device || prior.inode !== current.inode))
      throw new ChangedVideoSource("Previously verified video source file changed");
    identities[file.index] = current;
  }
  if (JSON.stringify(await readCanonicalDownload(contentRoot, sourceRoot)) !== JSON.stringify(reservation))
    throw new Error("Video canonical source reservation changed");
  return identities;
}
