import type { Transfer } from "./values/engine";
import { readPartSnapshot } from "./parts";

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

type Prefill = TransferObservation & {
  sizeBytes:number|null; verifiedBytes?:number; uncheckedBytes?:number;
  seedOnly?:boolean; downloadedEver?:number;
};

export function retainsPrefill(seen: Prefill, size: number, minimum: number) {
  return Number.isSafeInteger(minimum) && minimum > 0 && size >= minimum &&
    seen.sizeBytes === size && seen.uncheckedBytes === 0 && Number.isSafeInteger(seen.verifiedBytes) &&
    seen.verifiedBytes! <= size && seen.verifiedBytes! >= minimum && !seen.seedOnly &&
    !seen.integrityError && (!seen.errorKind || seen.errorKind === "tracker") && seen.state !== "checking";
}

export function verifiedLocalBytes(seen: Prefill, size: number, minimum: number) {
  return seen.state === "inactive" && seen.downloadedEver === 0 && retainsPrefill(seen,size,minimum)
    ? seen.verifiedBytes! : 0;
}

// A completed download cannot establish how many bytes were present before
// we started. Only the original, persisted lower bound survives a resume.
export async function verifyPrefill(input: {
  size:number; minimum:number; priorBytes?:number; deadline?:number;
  allowed():boolean;
  observe():Promise<Prefill>;
  pin(deadline:number):void;
  verifyLocalPieces():Promise<void>;
  park(seen:Prefill,delay:number):never;
}) {
  const {size,minimum,priorBytes} = input;
  let seen = await input.observe();
  if (!input.allowed()) return 0;
  const deadline = input.deadline ?? Date.now() + 30 * 60_000;
  if (priorBytes === undefined && !input.deadline) {
    const local = verifiedLocalBytes(seen,size,minimum);
    if (local) return local;
    if (seen.state !== "checking" && (seen.state !== "inactive" || seen.downloadedEver !== 0 ||
        seen.seedOnly || seen.integrityError || seen.errorKind === "storage")) return 0;
    input.pin(deadline);
    if (seen.state !== "checking") {
      await input.verifyLocalPieces();
      seen = await input.observe();
      if (!input.allowed()) return 0;
    }
  }
  if (seen.state === "checking") {
    const remaining = deadline-Date.now();
    if (remaining <= 0) return 0;
    return input.park(seen,Math.min(5000,remaining));
  }
  if (priorBytes !== undefined)
    return priorBytes >= minimum && retainsPrefill(seen,size,priorBytes) ? priorBytes : 0;
  return verifiedLocalBytes(seen,size,minimum);
}

export const DOWNLOAD_STALL_MS = 10 * 60_000;
export const DOWNLOAD_LIMIT_MS = 24 * 60 * 60_000;

export function assertReadable(snapshot: TransferObservation) {
  if (snapshot.errorKind === "storage" && !snapshot.integrityError)
    throw new Error("Torrent client reported a storage error; download retained");
}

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

function progressWindow(seen:TransferObservation, previous:DownloadProgress|undefined, stallMs:number, resumable:boolean) {
  const {now,...next} = advanceDownloadProgress(seen,previous);
  let progress:DownloadProgress = next;
  if (resumable && previous) {
    // An inactive client's old rate or missing telemetry is not progress.
    // A higher byte count, however, proves that the restart did useful work.
    if (next.lastBytes <= previous.lastBytes) progress = previous;
    else if (previous.awaitingStart) progress = { ...next, awaitingStart:true };
  }
  return {progress,now,remaining:downloadDeadline(progress,stallMs)-now};
}

const parkDelay = (remaining:number, complete=false) => Math.min(complete ? 1000 : 60_000,remaining);

export type SavedProgress = {progress:DownloadProgress; offline:boolean; seedPoll?:number; storageBlocked?:boolean; reconsiderAt?:number};

// One connectivity check for the whole snapshot, but each transfer keeps
// its own clock. Never let a busy sibling renew another member's deadline.
export type Replacement = boolean | {retryInMs:number};
type Observed = TransferObservation & {seedOnly?:boolean};
// A complete, stopped download is readable. It is not an active cross-seed.
// A seed-only attachment must never fall through to normal download recovery.
export const seedMismatch = {kind:"incompatible", reason:"Client reported a piece mismatch"} as const;

export async function admitSeed<T extends Observed>(port:{
  wait:ObservationWait;
  delay?:number;
  limit?:number;
  protect?():Promise<void>;
  read():Promise<T>;
  pause(seen:T):Promise<void>;
  start(seen:T):Promise<void>;
  mismatch(seen:T):Promise<void>;
}) {
  const [saved] = port.wait.subscribe();
  const poll = saved?.seedPoll ?? 0;
  let seen:T;
  try {
    seen = await port.read();
    if (!seen.seedOnly) throw new Error("Lost seed-only protection");
    if (seen.integrityError === "piece-mismatch") {
      await port.mismatch(seen);
      return seedMismatch;
    }
    const failure = seen.state === "checking" ? "Client attempted a bulk check instead of optimistic seeding"
      : seen.errorKind === "storage" || seen.errorKind === "unknown" ? "Local engine error while admitting optimistic seed"
      : poll >= (port.limit ?? 1200) ? "Client did not admit the optimistic seed within its bounded window" : null;
    if (failure) {
      await port.pause(seen);
      return {kind:"stalled", reason:failure + "; registration paused"} as const;
    }
    if (seen.complete && seen.state === "seeding")
      return {kind:"seeding",reason:"Seeding without a bulk hash scan; client checks requested pieces lazily"} as const;
    if (seen.complete && seen.state === "inactive") await port.start(seen);
  } catch (error) {
    try { await port.protect?.(); } catch { /* Preserve the original ownership or client error. */ }
    throw error;
  }
  // Suspension is control flow, not a client failure. Never pause a seed
  // just because the operation yielded its lease.
  return port.wait.park([{progress:advanceDownloadProgress(seen,saved?.progress),offline:false,seedPoll:poll+1}],port.delay ?? 500);
}

type ObservationPolicy<T> = {
  online?: () => Promise<boolean>;
  assertActive(): void;
  stallMs?: number;
  isComplete?: (seen:T) => boolean;
  canWait?: (seen:T) => boolean;
  readyForInspection?: () => Promise<boolean>;
  initialProgress?: (seen:T) => DownloadProgress | undefined;
  resume?: (index:number) => Promise<unknown>;
  resumeWhenStable?: (index:number) => Promise<unknown>;
  canReplace?: () => Replacement | Promise<Replacement>;
};

export type ObservationWait = {
  subscribe(): readonly (SavedProgress|undefined)[];
  park(saved:SavedProgress[],delay:number):never;
};

// Notifications invalidate a snapshot; they never stand in for a client read.
export async function observeTransfers<P,T extends Observed,F = never>(input:ObservationPolicy<T> & {
  parts:readonly P[];
  wait:ObservationWait;
  read():Promise<readonly (T|null)[]>;
  validate(part:P,row:T):void;
  qualify?(rows:readonly (T|null)[]):Promise<F|undefined>;
  blocked?():F|undefined;
  partial?(complete:readonly P[],park:()=>never):F|undefined;
  record?(row:T,index:number):void;
  seal?(part:P,row:T):Promise<unknown>|undefined;
  pause?(part:P,row:T):Promise<unknown>|undefined;
}) {
  const {parts,wait,assertActive} = input;
  assertActive();
  const saved = wait.subscribe();
  if (!parts.length || parts.length !== saved.length) throw new Error("Incomplete observation group");
  const read = () => readPartSnapshot(parts,input.read,input.validate);
  let snapshot = await read();
  if (input.qualify) {
    assertActive();
    const refused = await input.qualify(snapshot);
    assertActive();
    if (refused !== undefined) return refused;
    // Coverage review may span a provider call. It cannot authorize effects
    // or completion using the observation from before that call.
    snapshot = await read();
  }
  assertActive();
  const failure = input.blocked?.();
  if (failure !== undefined) return failure;
  snapshot.forEach((row,index) => { if (row) input.record?.(row,index); });
  const next = await scheduleObservation(snapshot,saved,input);
  assertActive();
  async function sealCompleted(rows:readonly T[], selected?:ReadonlySet<P>) {
    if (!input.seal) return;
    for (const [i,part] of parts.entries()) {
      if (selected && !selected.has(part)) continue;
      const seal = input.seal(part,rows[i]!);
      if (seal) { await seal; assertActive(); }
    }
  }
  if (next.kind === "complete") {
    await sealCompleted(next.rows);
    return next;
  }
  if (next.kind !== "wait") {
    const part = parts[next.index]!;
    const seen = snapshot[next.index] ?? null;
    const pause = seen && input.pause?.(part,seen);
    if (pause) { await pause; assertActive(); }
    return {kind:next.kind,part,seen} as const;
  }
  const park = () => wait.park(next.saved,next.delay);
  if (input.partial && !input.readyForInspection) {
    const complete = parts.filter((_,i) => downloadComplete(next.rows[i]!) &&
      (!input.isComplete || input.isComplete(next.rows[i]!)));
    if (complete.length) {
      await sealCompleted(next.rows,new Set(complete));
      const batch = input.partial(complete,park);
      if (batch !== undefined) return batch;
    }
  }
  return park();
}

export async function scheduleObservation<T extends Observed>(
  snapshot: readonly (T|null)[], savedBefore: readonly (SavedProgress|undefined)[], options:ObservationPolicy<T>) {
  if (!snapshot.length || snapshot.length !== savedBefore.length) throw new Error("Incomplete observation group");
  const missing = snapshot.lastIndexOf(null);
  if (missing !== -1) return {kind:"missing-transfer",index:missing} as const;
  const rows = snapshot.filter((seen): seen is T => seen !== null);
  const complete = rows.map(seen => downloadComplete(seen) && (!options.isComplete || options.isComplete(seen)));
  const awaitingSeal = complete.every(Boolean);
  if (awaitingSeal) {
    const ready = !options.readyForInspection || await options.readyForInspection();
    options.assertActive();
    if (ready) return {kind:"complete",rows} as const;
  }
  const rejected = rows.findIndex((seen,i) => !complete[i] && (seen.integrityError ||
    (seen.errorKind !== "storage" && (seen.seedOnly || options.canWait?.(seen) === false))));
  if (rejected !== -1) return {kind:"stalled",index:rejected} as const;
  const stallMs = options.stallMs ?? DOWNLOAD_STALL_MS;
  const clocks = rows.map((seen,i) => {
    const previous = savedBefore[i];
    const progress = previous?.storageBlocked ? undefined : previous?.progress ?? options.initialProgress?.(seen);
    const resumable = !complete[i] && seen.state === "inactive" && !!options.resume;
    return {seen,previous,resumable,...progressWindow(seen,progress,stallMs,resumable)};
  });
  // A full disk is not a failure of the selected release. Hold every member
  // and start a fresh observation window when the client clears the error.
  if (rows.some(seen => seen.errorKind === "storage")) {
    options.assertActive();
    const saved = clocks.map(({progress,previous}):SavedProgress =>
      ({...previous,progress,offline:false,storageBlocked:true}));
    return {kind:"wait" as const,rows,saved,delay:60_000,remaining:60_000};
  }
  const due = ({seen,remaining,previous}:typeof clocks[number]) =>
    !seen.complete && seen.state !== "checking" && (remaining <= 0 || previous?.offline);
  const offline = clocks.some(due) && !!options.online && !await options.online();
  options.assertActive();
  const saved:SavedProgress[] = [];
  let replacement:Replacement|undefined;
  let remaining = Infinity;
  for (const [i,clock] of clocks.entries()) {
    const {previous,resumable,seen} = clock;
    if (offline) clock.remaining = 60_000;
    else if (seen.complete || seen.state === "checking") clock.remaining = downloadComplete(seen) ? 60_000 : 5_000;
    else if (due(clock)) {
      // Grant one guarded restart, or a fresh stall window on reconnect,
      // without extending the original hard deadline.
      if (previous?.offline || (resumable && !clock.progress.awaitingStart)) {
        clock.progress = {...clock.progress,progressedAt:clock.now,awaitingStart:!!resumable};
        clock.remaining = downloadDeadline(clock.progress,stallMs) - clock.now;
      }
      if (clock.remaining <= 0) {
        // An elapsed deadline authorizes looking for a replacement, not
        // losing the current transfer. Keep its actual last-progress time.
        const review = previous?.reconsiderAt ?? 0;
        if (clock.now >= review) {
          replacement ??= options.canReplace ? await options.canReplace() : true;
          options.assertActive();
          if (replacement === true) return {kind:"stalled",index:i} as const;
        }
        const delay = typeof replacement === "object" ? replacement.retryInMs : stallMs || DOWNLOAD_STALL_MS;
        const reconsiderAt = review > clock.now ? review : clock.now + delay;
        remaining = Math.min(remaining,reconsiderAt-clock.now);
        saved.push({progress:clock.progress,offline:false,reconsiderAt});
        continue;
      }
    }
    remaining = Math.min(remaining,clock.remaining);
    saved.push({progress:clock.progress,offline,...(previous?.reconsiderAt && previous.reconsiderAt > clock.now
      ? {reconsiderAt:previous.reconsiderAt} : {})});
  }
  if (!offline) for (const [i,seen] of rows.entries()) {
    const start = seen.state === "inactive" ? options.resume : seen.state === "checking" ? options.resumeWhenStable : undefined;
    if (start) {
      await start(i);
      options.assertActive();
    }
  }
  return {kind:"wait" as const,rows,saved,remaining,delay:parkDelay(remaining,awaitingSeal)};
}
