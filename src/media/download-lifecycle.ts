import { assertReadable } from "@podible/engine/observation";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "./torrent-client";

export { DOWNLOAD_STALL_MS, advanceDownloadProgress, downloadComplete, type DownloadProgress } from "@podible/engine/observation";

export function matchesTorrent(snapshot: TorrentSnapshot, ref: TorrentRef, location: DownloadLocation) {
  return snapshot.ref.clientId === ref.clientId && snapshot.ref.nativeId === ref.nativeId &&
    snapshot.location.rootId === location.rootId && snapshot.location.relativePath === location.relativePath;
}

export function assertDownloadIdentity(snapshot: TorrentSnapshot, ref: TorrentRef, location: DownloadLocation) {
  if (!matchesTorrent(snapshot, ref, location))
    throw new Error("Torrent observation changed identity or layout");
}

export function assertDownloadObservation(snapshot: TorrentSnapshot, ref: TorrentRef, location: DownloadLocation) {
  assertDownloadIdentity(snapshot,ref,location);
  assertReadable(snapshot);
}

export function downloadRemainingBytes(snapshot: Pick<TorrentSnapshot, "sizeBytes" | "bytesDone">): number | null {
  return snapshot.sizeBytes !== null && snapshot.bytesDone !== null &&
    Number.isFinite(snapshot.sizeBytes) && Number.isFinite(snapshot.bytesDone)
    ? Math.max(0, snapshot.sizeBytes - snapshot.bytesDone) : null;
}
