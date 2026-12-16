import { pauseIfUnneeded, resumeDownload, type DownloadClaim } from "../media/transfer-controls";
import { readCanonicalDownload, sealCanonicalDownload } from "../media/canonical-download";
import { TorrentNotFoundError, type TorrentClient } from "../media/torrent-client";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import { advanceDownloadProgress, downloadComplete, downloadDeadline, DOWNLOAD_STALL_MS, assertDownloadObservation, downloadPollDecision,
  type DownloadProgress } from "../media/download-lifecycle";
import { assertWorkerActive, durableStep, type WorkerContext } from "./context";
import { assertVideoStorage } from "../media/video-storage";
import { currentEffects, effectPhaseReceipt } from "../runtime/execution-effects";
import { recoverCommitted, verificationCheck, verificationWindow, type PublicationBatch } from "@podible/engine/activation";
import { fingerprint } from "../media/ranking";
import { physicalFileProof } from "../media/file-inventory";
import { withPublicationLock } from "../media/publication";
import { reconcileLibraryView, type PublishedViewEntry } from "../media/library-view";
import path from "node:path";
import { z } from "zod";

type SavedProgress = { progress: DownloadProgress; offline: boolean };

function physicalMember(root: string, file: {id:string;relativePath:string;sizeBytes:number}) {
  const source = path.resolve(root,file.relativePath);
  if (!source.startsWith(root + path.sep)) throw new Error("Publication file escaped its canonical root");
  return {id:file.id,path:source,size:file.sizeBytes};
}

// The attempt identifies what to look up, not what is still selected.
// Multiple members of a pack may refer to the same physical file.
export async function recoverPublishedView<Roots extends {contentRoot:string;viewRoot:string}>(ctx: WorkerContext, input: {
  roots(): Roots;
  selected(): readonly { itemId:string; versionId:number; episodeId:number|null }[];
  files(id:number): readonly { id:string; relativePath:string; sizeBytes:number; episodeIds?:readonly number[] }[];
  view(roots: Roots): PublishedViewEntry[];
}) {
  const active = () => assertWorkerActive(ctx);
  active();
  if (!input.selected().length) return;
  const roots = input.roots();
  const contentRoot = path.resolve(roots.contentRoot);
  await withPublicationLock(roots.viewRoot, () => recoverCommitted({
    assertActive: active,
    read() {
      const items = input.selected();
      if (!items.length) return [];
      const files = input.files(items[0]!.versionId);
      return items.map(({itemId,versionId,episodeId}) => ({
        itemId, identity:String(versionId),
        files:files.filter(file => episodeId === null || file.episodeIds?.includes(episodeId))
          .map(file => physicalMember(contentRoot,file)),
      }));
    },
    async verify(files) {
      await assertVideoStorage(ctx.repo,contentRoot);
      active();
      return await physicalFileProof(files) !== null;
    },
    transaction: commit => ctx.repo.transaction(commit),
    acknowledge: () => new Map(input.selected().map(item => [item.itemId,item.versionId])),
    async reconcile(selected) {
      // Cleanup needs the complete manifest, but an unchanged link for a
      // different policy is not ours to repair just because it shares bytes.
      const entries = input.view(roots);
      const paths = entries.filter(entry => entry.itemIds.every(id => selected.get(id) === entry.versionId))
        .map(entry => entry.relativePath);
      await reconcileLibraryView({...roots,entries,recheckUnchangedPaths:new Set(paths),assertActive:active});
    },
    changed: "Selection changed during recovery",
    unavailable: "Committed publication files are unavailable",
  }));
}

export type TransferWait = {
  begin(name: string, ref: TorrentRef, location: DownloadLocation): SavedProgress | undefined;
  park(saved: SavedProgress, delay: number): never;
};

type DownloadWatch = {
  ref: TorrentRef;
  location: DownloadLocation;
  observe: () => Promise<TorrentSnapshot | null>;
  onObservation?: (seen: TorrentSnapshot) => void;
  isComplete?: (seen: TorrentSnapshot) => boolean;
  readyForInspection?: () => Promise<boolean>;
  canWait?: (seen: TorrentSnapshot) => boolean;
  resume?: () => Promise<unknown>;
  resumeWhenStable?: () => Promise<unknown>;
  stallMs?: number;
  pollMs?: number;
  initialProgress?: (seen: TorrentSnapshot) => DownloadProgress | undefined;
};

function progressWindow(seen:TorrentSnapshot, previous:DownloadProgress|undefined, stallMs:number, resumable:boolean) {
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

// A sibling may record progress, but not make restart or recovery decisions.
export function passiveWait(seen:TorrentSnapshot, previous?:DownloadProgress) {
  if (seen.state !== "downloading" || seen.seedOnly || seen.integrityError || seen.errorKind === "storage") return;
  const {progress,remaining} = progressWindow(seen,previous,DOWNLOAD_STALL_MS,false);
  if (remaining > 0) return {progress,delay:parkDelay(remaining)};
}

export async function waitForTorrentCompletion(ctx: Partial<Pick<WorkerContext,
  "execution" | "transferWait" | "downloadNetworkAvailable" | "assertOperationActive" | "getSettings">>,
  name: string, watch: DownloadWatch) {
  const { execution } = ctx;
  const stallMs = watch.stallMs ?? DOWNLOAD_STALL_MS;
  if (execution && ctx.transferWait) throw new Error("Conflicting transfer owners");
  const prior = ctx.transferWait?.begin(name, watch.ref, watch.location);
  let progress = prior?.progress;
  let offline = prior?.offline ?? false;
  for (let index = 0; ; index++) {
    // The SQLite subscription is committed before any client read. A wake
    // is only a hint: never replay an earlier observation or recovery verdict.
    assertWorkerActive(ctx);
    const seen = await watch.observe();
    assertWorkerActive(ctx);
    if (!seen) return { complete:false, seen };
    assertDownloadObservation(seen, watch.ref, watch.location);
    watch.onObservation?.(seen);
    const complete = downloadComplete(seen) && (!watch.isComplete || watch.isComplete(seen));
    if (complete) {
      if (!watch.readyForInspection || await watch.readyForInspection()) return { complete, seen };
    } else if (seen.seedOnly || seen.integrityError || (watch.canWait && !watch.canWait(seen))) {
      return { complete:false, seen };
    }
    const previous = progress ?? watch.initialProgress?.(seen);
    const resumable = !complete && seen.state === "inactive" && !!watch.resume;
    const next = progressWindow(seen,previous,stallMs,resumable);
    progress = next.progress;
    let remaining = next.remaining;
    if (offline || remaining <= 0) {
      const online = !ctx.downloadNetworkAvailable ||
        await ctx.downloadNetworkAvailable();
      assertWorkerActive(ctx);
      if (!online) {
        offline = true;
        remaining = 60_000;
      } else {
        // A pause can outlive its acknowledgement. Allow one guarded restart
        // after a stall, or reconnection after an outage, within the original limit.
        if (!offline && (!resumable || progress.awaitingStart)) return { complete: false, seen };
        offline = false;
        progress = { ...progress, progressedAt: next.now, awaitingStart: resumable };
        remaining = downloadDeadline(progress, stallMs) - next.now;
        if (remaining <= 0) return { complete: false, seen };
      }
    }
    const start = seen.state === "inactive" ? watch.resume : seen.state === "checking" ? watch.resumeWhenStable : undefined;
    if (start && !offline) await durableStep(ctx, `${name}:resume:${index}`, start);
    // The writer's seal is local, so it won't trigger a daemon event.
    ctx.transferWait?.park({ progress, offline }, parkDelay(remaining,complete));
    const interval = watch.pollMs ?? downloadPollDecision(seen, ctx.getSettings?.().polling.rtorrentMs ?? 5000).pollMs;
    const delay = offline ? remaining : Math.min(interval, remaining);
    if (execution) await execution.sleep(`${name}:wait:${index}`, delay);
    else await Bun.sleep(delay);
  }
}

const projection = z.strictObject({
  acquisitionId: z.int().positive(), versionId: z.int().positive(),
  configuration: z.string().length(64), items: z.array(z.int().positive()).min(1),
  promotion: z.string().length(64).optional(),
});

export function pendingProjection(ctx: Pick<WorkerContext, "publicationWait">) {
  return projection.optional().parse(ctx.publicationWait?.pending);
}

// Snapshot the imported version, not the mutable selection or daemon
// telemetry. A second policy may publish the same movie without changing it.
export async function videoPublicationInventory(ctx: Pick<WorkerContext,"publicationWait">,
  repo: WorkerContext["repo"]["movies" | "tv"], contentRoot: string, versionId: number,
  expected?: { ref: TorrentRef; offerKey: string; downloadId?: number }) {
  const snapshot = () => {
    const version = repo.version(versionId);
    if (!version?.files.length) throw new Error("Missing publication files");
    const sources = repo.versionDownloads(versionId);
    const [origin] = sources;
    if (expected && (!origin || sources.length !== 1 || origin.client_id !== expected.ref.clientId ||
        origin.native_id !== expected.ref.nativeId || origin.offer_key !== expected.offerKey ||
        (expected.downloadId !== undefined && origin.id !== expected.downloadId)))
      throw new Error("Missing or conflicting publication source");
    return [version, sources.map(row => [row.id,row.client_id,row.native_id,row.offer_key,row.location_json])] as const;
  };
  const initial = snapshot();
  const root = path.resolve(contentRoot);
  const files = initial[0].files.map(file => physicalMember(root,file));
  const proof = await physicalFileProof(files);
  if (!proof) throw new Error("Publication content no longer matches its recorded files");
  const seal = fingerprint([initial,proof]);
  ctx.publicationWait?.assertSeal(seal);
  const read = () => fingerprint([snapshot(),proof]);
  if (read() !== seal) throw new Error("Publication changed while checking staged files");
  return {
    seal, read,
    async confirmFiles() {
      if (await physicalFileProof(files) !== proof) throw new Error("Publication files changed during verification");
    },
  };
}

export async function publishWhenVerified(ctx: Pick<WorkerContext, "onPlexChange" | "publicationWait" | "connectPublisher">, input: {
  identity?: z.infer<typeof projection>;
  inventory?: PublicationBatch["inventory"];
  section: string; timing?: { plexAttempts?: number; plexRetryMs?: number };
  attempt(scan: boolean, pendingIsExpected: boolean): Promise<boolean>;
  assertActive(): void;
  isStaged(): boolean;
  failure: string;
}) {
  let window = verificationWindow(Date.now(), input.timing?.plexAttempts, input.timing?.plexRetryMs);
  const signal = currentEffects()?.signal;
  for (;;) {
    input.assertActive();
    signal?.throwIfAborted();
    // Subscribe before checking. A notification only invalidates the last
    // observation; neither it nor a successful scan proves the exact path.
    if (ctx.publicationWait && !input.inventory) throw new Error("Missing publication inventory");
    const durable = ctx.publicationWait?.begin("plex:" + input.section, projection.parse(input.identity), input.inventory!.seal, window);
    const check = durable ?? verificationCheck(window, Date.now());
    ctx.connectPublisher?.();
    const wake = Promise.withResolvers<void>();
    const notify = () => wake.resolve();
    const unsubscribe = ctx.onPlexChange?.(input.section, durable?.wake ?? notify);
    signal?.addEventListener("abort", notify, { once: true });
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      if (await input.attempt(check.scan, true)) return;
      input.assertActive();
      signal?.throwIfAborted();
      const scanned = check.scan && input.isStaged();
      if ("pending" in check) return check.pending(input.failure, scanned);
      if (scanned) window = check.afterScan;
      if (check.final) throw new Error(input.failure);
      const due = check.nextRead(Date.now());
      timer = setTimeout(notify, Math.max(0, due - Date.now()));
      await wake.promise;
    } finally {
      clearTimeout(timer);
      unsubscribe?.();
      signal?.removeEventListener("abort", notify);
    }
  }
}

// An attachment may be shared even when the original add was exclusive.
// pauseIfUnneeded checks for new consumers under the registration lock.
export async function finishAttachedDownload(
  ctx: Pick<WorkerContext, "execution" | "transferWait" | "downloadNetworkAvailable" | "onAcquisitionChange">,
  prefix: string,
  input: {
    client: TorrentClient;
    claim: DownloadClaim & { records: { observeDownload(id: number, seen: TorrentSnapshot): void } };
    contentRoot: string;
    sourceRoot: string;
    stallStep: "stall" | "retain-stalled";
    stallMs?: number;
    pollMs?: number;
    shared?: boolean;
    observation?: Pick<DownloadWatch,"isComplete" | "canWait">;
    guardedResume?: () => Promise<unknown>;
  },
) {
  const { claim, client, shared } = input;
  const { ref, location, assertActive } = claim;
  const resume = shared ? undefined : input.guardedResume ?? (() => resumeDownload(client, claim));
  const { complete, seen } = await waitForTorrentCompletion(ctx, prefix, {
    ...input.observation,
    ref, location, stallMs: input.stallMs, pollMs: input.pollMs,
    observe: async () => {
      assertActive();
      try { return await client.inspect(ref); }
      catch (error) {
        assertActive();
        if (shared && error instanceof TorrentNotFoundError) return null;
        throw error;
      }
    },
    readyForInspection: shared ? async () => {
      const plan = await readCanonicalDownload(input.contentRoot, input.sourceRoot);
      assertActive();
      if (!plan) return true;
      if (!plan.ready || plan.clientId !== ref.clientId || plan.infoHash !== ref.nativeId)
        throw new Error("Shared download reservation changed");
      return plan.sealed;
    } : undefined,
    onObservation: observed => {
      assertActive();
      claim.records.observeDownload(claim.downloadId, observed);
      ctx.onAcquisitionChange?.();
    },
    resume,
    resumeWhenStable: !input.guardedResume && client.resumeWhenStable ? resume : undefined,
  });
  if (!complete) {
    // Replacement alone never grants control over a shared or seed-only registration.
    if (seen && !shared && !seen.seedOnly)
      await durableStep(ctx, `${prefix}:${input.stallStep}`, () => pauseIfUnneeded(client, { ...claim, observed: seen }));
    return false;
  }
  if (shared) return true;
  await durableStep(ctx, `${prefix}:seal-download`, async () => {
    await sealCanonicalDownload(input.contentRoot, input.sourceRoot, client, ref, assertActive);
    return { phases: effectPhaseReceipt() };
  });
  return true;
}
