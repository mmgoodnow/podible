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

export function downloadPollDecision(snapshot: TorrentSnapshot, configuredPollMs: number) {
  const maxPollMs = Math.max(500, Math.trunc(configuredPollMs || 5000));
  const leftBytes = downloadRemainingBytes(snapshot);
  const downRate = snapshot.downloadBytesPerSecond;
  const base = { pollMs: maxPollMs, leftBytes, downRate, etaSeconds: null as number | null };
  if (leftBytes === null) return { ...base, reason: "fallback_no_left_bytes" };
  if (downRate === null || !Number.isFinite(downRate)) return { ...base, reason: "fallback_no_down_rate" };
  if (downRate <= 0) return { ...base, reason: "fallback_nonpositive_rate" };
  const etaSeconds = leftBytes / downRate;
  if (!Number.isFinite(etaSeconds) || etaSeconds < 0) return { ...base, reason: "fallback_invalid_eta" };
  if (etaSeconds <= 30) return { ...base, pollMs: Math.min(maxPollMs, 500), etaSeconds, reason: "eta_fast" };
  if (etaSeconds <= 120) return { ...base, pollMs: Math.min(maxPollMs, 2000), etaSeconds, reason: "eta_mid" };
  return { ...base, etaSeconds, reason: "eta_slow" };
}
