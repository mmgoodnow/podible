import { createHash } from "node:crypto";
import type { BookFormat } from "./formats";

// The source identity must survive both an interrupted import and an
// upgrade from a persisted selection. The caller's file order is significant.
export function manualSourceHash(bookId: number, media: BookFormat, key: string,
  { basePath, selectedPaths, localProof }: { basePath: string; selectedPaths: readonly string[]; localProof: string }) {
  return createHash("sha1").update(JSON.stringify([bookId, media, key, basePath, selectedPaths, localProof])).digest("hex");
}
