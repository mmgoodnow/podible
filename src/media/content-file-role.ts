import { videoExtensions } from "@podible/video/containers";
import path from "node:path";

const contentExtensions = new Set([
  ...videoExtensions,
  ".m4b", ".m4a", ".mp3", ".flac", ".ogg", ".opus", ".wav", ".aac",
  ".epub", ".pdf", ".mobi", ".azw", ".azw3", ".djvu", ".cbz", ".cbr",
]);

export function torrentFileRole(filename: string): "content" | "sidecar" {
  return contentExtensions.has(path.posix.extname(filename).toLowerCase()) ? "content" : "sidecar";
}
