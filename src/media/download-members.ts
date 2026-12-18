import { promises as fs } from "node:fs";
import path from "node:path";
import { z } from "zod";
import { readCanonicalDownload, resolveDownloadMembers } from "./canonical-download";

const count = z.number().int().nonnegative().safe();
export const videoFileIdentity = z.object({ mtimeMs: z.number(), ctimeMs: z.number(), device: count, inode: count });
type FileIdentity = z.infer<typeof videoFileIdentity>;

export class ChangedVideoSource extends Error {}

/** Check the whole mapping, including sidecars, before probing any playable member. */
export async function inspectDownloadMembers(input: {
  sourceRoot: string;
  files: readonly { index: number; path: string }[];
  manifest: readonly { path: string; size: number; identity?: FileIdentity }[];
} & ({managedRoot:string} | {downloads:string; contentRoot:string})) {
  const { sourceRoot, files, manifest } = input;
  const root = "downloads" in input ? input.downloads : path.resolve(input.managedRoot, "downloads");
  if (!sourceRoot.startsWith(root + path.sep) || await fs.realpath(root) !== root || await fs.realpath(sourceRoot) !== sourceRoot)
    throw new Error("Download source layout is not canonical");
  if (!files.length || files.length !== manifest.length || new Set(files.map(file => file.index)).size !== manifest.length)
    throw new Error("Client file manifest changed");
  const contentRoot = "contentRoot" in input ? input.contentRoot : path.join(input.managedRoot, "objects");
  const reservation = await readCanonicalDownload(contentRoot, sourceRoot);
  const resolve = resolveDownloadMembers(contentRoot, sourceRoot, reservation);
  const identities: FileIdentity[] = [];
  for (const file of files) {
    const expected = manifest[file.index];
    if (!Number.isInteger(file.index) || !expected || file.path !== path.resolve(sourceRoot, expected.path) ||
      !path.resolve(file.path).startsWith(sourceRoot + path.sep))
      throw new Error("Client file mapping escaped its layout");
    const resolved = await resolve(file.path, expected.size);
    const stat = await fs.lstat(resolved.path);
    if (!stat.isFile() || stat.size !== expected.size || BigInt(stat.dev) !== resolved.stat.dev || BigInt(stat.ino) !== resolved.stat.ino)
      throw new Error("Completed file changed during verification");
    const current = { mtimeMs: stat.mtimeMs, ctimeMs: stat.ctimeMs, device: stat.dev, inode: stat.ino };
    const prior = expected.identity;
    if (prior && (prior.mtimeMs !== current.mtimeMs || prior.ctimeMs !== current.ctimeMs ||
      prior.device !== current.device || prior.inode !== current.inode))
      throw new ChangedVideoSource("Previously verified video source file changed");
    identities[file.index] = current;
  }
  if (JSON.stringify(await readCanonicalDownload(contentRoot, sourceRoot)) !== JSON.stringify(reservation))
    throw new Error("Download source reservation changed");
  return identities;
}
