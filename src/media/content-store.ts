import { isVideoExtension } from "@podible/video/containers";
import { lstatSync, realpathSync } from "node:fs";
import path from "node:path";
import { z } from "zod";
import { finalizeCanonicalDownloadFile, readCanonicalDownload } from "./canonical-download";
import { adoptManagedObject, resolveManagedSource } from "./managed-object";
import { managedId, managedPath } from "./storage-paths";

/** Existing reservations finalize in place. Ordinary transfers share book and video adoption. */
export async function adoptContentFile(input: {
  contentRoot: string;
  sourceRoot: string;
  sourcePath: string;
  fileId: string;
  expectedSize: number;
  assertActive?: () => void;
}) {
  const {contentRoot,sourceRoot,sourcePath,expectedSize,assertActive} = input;
  const reserved = await readCanonicalDownload(contentRoot,sourceRoot)
    ? await finalizeCanonicalDownloadFile(contentRoot,sourceRoot,sourcePath,expectedSize,assertActive) : null;
  if (reserved) return reserved;
  const id = managedId.parse(input.fileId);
  const sizeBytes = z.number().int().nonnegative().safe().parse(expectedSize);
  const extension = path.extname(sourcePath).toLowerCase();
  if (!isVideoExtension(extension)) throw Error("Unsupported content container");
  const relativePath = managedPath(id,extension);
  if (!sourcePath.startsWith(sourceRoot+path.sep) || realpathSync(sourceRoot)!==sourceRoot ||
      (lstatSync(sourcePath).isSymbolicLink() && resolveManagedSource(contentRoot,sourcePath,true)!==path.join(contentRoot,relativePath)))
    throw Error("Source escapes canonical client layout");
  await adoptManagedObject({contentRoot,source:sourcePath,id,relativePath,sizeBytes,check:assertActive});
  return {id,relativePath,sizeBytes};
}
