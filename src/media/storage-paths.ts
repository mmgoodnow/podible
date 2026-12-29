import path from "node:path";
import { z } from "zod";
import type { DownloadLocation } from "@podible/engine/observation";

export function downloadDirectory(layout: { downloadRoot: string; rootId: string }, location: DownloadLocation) {
  const root = path.resolve(layout.downloadRoot);
  const directory = path.resolve(root, location.relativePath);
  if (location.rootId !== layout.rootId || !directory.startsWith(root + path.sep))
    throw new Error("Download escaped its managed root");
  return directory;
}

export const storageRelativePath = z.string().min(1).refine(value => !path.isAbsolute(value) &&
  !/[\\\x00-\x1f\x7f]/.test(value) && value.split("/").every(part => part && part !== "." && part !== ".."));
export const storageSize = z.number().int().nonnegative().safe();

// Old rows can still be read. New files are addressed by the same stable
// fingerprint that was committed with the inspection.
export const managedId = z.union([z.string().regex(/^[a-f0-9]{64}$/), z.string().uuid()]);
export function managedPath(id: string, extension: string) {
  return managedId.parse(id).length === 64 ? id + extension : objectPath(id, extension);
}

export function objectPath(id: string, extension: string) {
  return `files/${id.slice(0, 2)}/${id}${extension}`;
}

export const finalizationPath = (canonical: string) => canonical + ".podible-finalized.json";
export const finalizedSchema = z.object({
  version: z.literal(2), contentOwner: z.string().uuid(),
  relativePath: storageRelativePath, id: z.string().uuid(), sizeBytes: storageSize,
  sha256: z.string().regex(/^[a-f0-9]{64}$/).optional(),
  device: z.string(), inode: z.string(), mtimeNs: z.string(), ctimeNs: z.string(),
});

export const adoptedFilePath = /^files\/([a-f0-9]{2})\/\1[a-f0-9]{62}\/content(?:\.[a-z0-9]{1,16})?$/;
export const adoptedRecordName = ".podible-file.json";
export const adoptedRecordSchema = z.object({
  dev: z.string().regex(/^\d+$/),
  ino: z.string().regex(/^\d+$/),
  size: z.string().regex(/^\d+$/),
  mtimeNs: z.string().regex(/^-?\d+$/),
  name: z.string().regex(/^content(?:\.[a-z0-9]{1,16})?$/),
});

export function matchesIdentity(
  file: { dev: bigint | string; ino: bigint | string; size: bigint | number; mtimeNs: bigint | string },
  record: { dev: string; ino: string; size: string; mtimeNs: string },
) {
  return String(file.dev) === record.dev && String(file.ino) === record.ino &&
    String(file.size) === record.size && String(file.mtimeNs) === record.mtimeNs;
}
