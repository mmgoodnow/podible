import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "./torrent-client";

export const DOWNLOAD_STALL_MS = 10 * 60_000;
const DOWNLOAD_LIMIT_MS = 24 * 60 * 60_000;

export function matchesTorrent(snapshot: TorrentSnapshot, ref: TorrentRef, location: DownloadLocation) {
  return snapshot.ref.clientId === ref.clientId && snapshot.ref.nativeId === ref.nativeId &&
    snapshot.location.rootId === location.rootId && snapshot.location.relativePath === location.relativePath;
}

export function assertDownloadObservation(snapshot: TorrentSnapshot, ref: TorrentRef, location: DownloadLocation) {
  if (!matchesTorrent(snapshot, ref, location))
    throw new Error("Torrent observation changed identity or layout");
  if (snapshot.errorKind === "storage" && !snapshot.integrityError)
    throw new Error("Torrent client reported a storage error; download retained");
}

// Choosing another release is independent of permission to touch the old one.
// Even an exclusive attachment must recheck current demand under the client lock.
export function downloadRecovery(seen: TorrentSnapshot | null, constraints: {
  attachment: "exclusive" | "shared" | "observe";
  exactEdition?: boolean;
}) {
  if (constraints.exactEdition) return "retain";
  if (!seen || seen.seedOnly || constraints.attachment !== "exclusive") return "replace";
  return "check-pause-and-replace";
}

export function downloadComplete(snapshot: TorrentSnapshot): boolean {
  return snapshot.complete && snapshot.state !== "checking" && !snapshot.integrityError && snapshot.errorKind !== "storage";
}

export function downloadRemainingBytes(snapshot: Pick<TorrentSnapshot, "sizeBytes" | "bytesDone">): number | null {
  return snapshot.sizeBytes !== null && snapshot.bytesDone !== null &&
    Number.isFinite(snapshot.sizeBytes) && Number.isFinite(snapshot.bytesDone)
    ? Math.max(0, snapshot.sizeBytes - snapshot.bytesDone) : null;
}

export type DownloadProgress = { lastBytes: number; progressedAt: number; startedAt: number };

export function advanceDownloadProgress(snapshot: TorrentSnapshot, previous?: DownloadProgress) {
  const now = Date.parse(snapshot.observedAt);
  if (!Number.isFinite(now)) throw new Error("Invalid client observation time");
  const active = snapshot.bytesDone === null || snapshot.bytesDone !== previous?.lastBytes ||
    snapshot.state === "checking" || (snapshot.downloadBytesPerSecond ?? 0) > 0;
  return {
    lastBytes: snapshot.bytesDone ?? -1,
    progressedAt: active || !previous ? now : previous.progressedAt,
    startedAt: previous?.startedAt ?? now,
    now,
  };
}

export function downloadDeadline(progress: DownloadProgress, stallMs: number) {
  return Math.min(progress.startedAt + DOWNLOAD_LIMIT_MS, stallMs > 0 ? progress.progressedAt + stallMs : Infinity);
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
