import type { Transfer } from "./values/engine";

export type TransferObservation = {
  state: "downloading" | "seeding" | "checking" | "inactive";
  complete: boolean;
  bytesDone: number | null;
  downloadBytesPerSecond: number | null;
  /** Tracker availability is independent of local file integrity; absent classification is not proof of safety. */
  errorKind?: "tracker" | "storage" | "unknown" | null;
  integrityError?: "piece-mismatch" | null;
  observedAt: string;
};

export type TorrentRef = { clientId: string; nativeId: string };
export type DownloadLocation = { rootId: string; relativePath: string };
export type TorrentSnapshot = TransferObservation & {
  ref: TorrentRef;
  location: DownloadLocation;
  /** Clients with instance IDs can fence a replacement across a lost removal reply. */
  registrationDigest?: string;
  verifiedBytes?: number;
  uncheckedBytes?: number;
  downloadedEver?: number;
  sizeBytes: number | null;
  message: string | null;
  completedAt?: string;
  seedOnly?: boolean;
};

export const DOWNLOAD_STALL_MS = 10 * 60_000;
export const DOWNLOAD_LIMIT_MS = 24 * 60 * 60_000;

export function downloadComplete(snapshot: TransferObservation): boolean {
  return settledSeed(snapshot.state,snapshot.complete) && !snapshot.integrityError && snapshot.errorKind !== "storage";
}

// A final byte count can arrive before the client has stopped downloading.
// It is not yet safe to rely on that registration as a surviving seed or retire it.
export function settledSeed(state: TransferObservation["state"], complete: boolean) {
  return complete && (state === "inactive" || state === "seeding");
}

export type DownloadProgress = { lastBytes: number; progressedAt: number; startedAt: number; awaitingStart?: boolean };

export function advanceDownloadProgress(snapshot: TransferObservation, previous?: DownloadProgress) {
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

function downloadDeadline(progress: DownloadProgress, stallMs: number) {
  return Math.min(progress.startedAt + DOWNLOAD_LIMIT_MS, stallMs > 0 ? progress.progressedAt + stallMs : Infinity);
}

// The observer needs network evidence only if the same sample could
// open recovery. An outage suspends both clocks until the first live poll.
export function recoveryDue(value: Transfer) {
  const p = value.progress;
  return !p?.offline && ((value.state === "error" && !!value.registration) ||
    (!!p && p.now >= downloadDeadline(p, DOWNLOAD_STALL_MS)));
}

export function needsConnectivity(value:Transfer, previous:Transfer["progress"], seen:TransferObservation) {
  return !!previous?.offline || recoveryDue({...value, progress:{
    ...advanceDownloadProgress(seen,previous), offline:false,
  }});
}
