import { pauseIfUnneeded, resumeDownload, type DownloadClaim } from "../media/transfer-controls";
import { readCanonicalDownload, sealCanonicalDownload } from "../media/canonical-download";
import { TorrentNotFoundError, type TorrentClient } from "../media/torrent-client";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import { observeTransfers, type DownloadProgress, type SavedProgress, type Replacement } from "@podible/engine/observation";
import { assertDownloadIdentity, downloadPollDecision } from "../media/download-lifecycle";
import { assertWorkerActive, type WorkerContext } from "./context";
import { assertVideoStorage } from "../media/video-storage";
import { currentEffects } from "../runtime/execution-effects";
import { recoverCommitted, verificationCheck, verificationWindow, type PublicationBatch } from "@podible/engine/activation";
import { fingerprint } from "../media/ranking";
import { physicalFileProof } from "../media/file-inventory";
import { withPublicationLock } from "../media/publication";
import { reconcileLibraryView, type PublishedViewEntry } from "../media/library-view";
import path from "node:path";
import { z } from "zod";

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
  canReplace?: () => Replacement | Promise<Replacement>;
  resume?: () => Promise<unknown>;
  resumeWhenStable?: () => Promise<unknown>;
  stallMs?: number;
  pollMs?: number;
  initialProgress?: (seen: TorrentSnapshot) => DownloadProgress | undefined;
};

export async function waitForTorrentCompletion(ctx: Partial<Pick<WorkerContext,
  "transferWait" | "downloadNetworkAvailable" | "assertOperationActive" | "getSettings">>,
  name: string, watch: DownloadWatch) {
  const {transferWait} = ctx;
  const next = await observeTransfers({
    ...watch, parts:[watch],
    assertActive:() => assertWorkerActive(ctx), online:ctx.downloadNetworkAvailable,
    wait:transferWait ? {
      subscribe:() => [transferWait.begin(name,watch.ref,watch.location)],
      park:(saved,delay) => transferWait.park(saved[0]!,delay),
    } : {
      interval:seen => watch.pollMs ?? downloadPollDecision(seen,ctx.getSettings?.().polling.rtorrentMs ?? 5000).pollMs,
      sleep:ms => Bun.sleep(ms),
    },
    read:async () => [await watch.observe()],
    validate:(part,seen) => assertDownloadIdentity(seen,part.ref,part.location),
    record:watch.onObservation,
  });
  return next.kind === "complete" ? {complete:true,seen:next.rows[0]!} : {complete:false,seen:next.seen};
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

type CompletionContext = Pick<WorkerContext, "transferWait" | "downloadNetworkAvailable" | "onAcquisitionChange" | "assertOperationActive" | "getSettings">;

// Control rights are independent: permission to resume does not grant
// permission to pause, and a shared reader may have neither.
export async function completeAttachment<T>(ctx: CompletionContext, name: string,
  input: Omit<DownloadWatch,"onObservation" | "resume" | "resumeWhenStable"> & {
    assertCurrent(): void;
    record(seen: TorrentSnapshot): void;
    control?: { resumeDownload(): Promise<unknown>; whenStable: boolean };
    pause?(seen: TorrentSnapshot): Promise<unknown>;
    seal?(): Promise<unknown>;
    inspection(): T;
    stalled(seen: TorrentSnapshot | null): T;
  }) {
  const current = () => {
    assertWorkerActive(ctx);
    input.assertCurrent();
  };
  const {control} = input;
  const resume = control && (() => {
    current();
    return control.resumeDownload();
  });
  const {complete,seen} = await waitForTorrentCompletion({...ctx,assertOperationActive:current},name,{
    ...input, resume, resumeWhenStable:input.control?.whenStable ? resume : undefined,
    onObservation(row) {
      current();
      input.record(row);
      ctx.onAcquisitionChange?.();
    },
  });
  current();
  if (!complete) {
    if (seen && !seen.seedOnly && input.pause) {
      await input.pause(seen);
      current();
    }
    return input.stalled(seen);
  }
  if (input.seal) {
    await input.seal();
    current();
  }
  return input.inspection();
}

// An attachment may be shared even when the original add was exclusive.
// pauseIfUnneeded checks for new consumers under the registration lock.
export async function finishAttachedDownload(
  ctx: CompletionContext,
  prefix: string,
  input: {
    client: TorrentClient;
    claim: DownloadClaim & { records: { observeDownload(id: number, seen: TorrentSnapshot): void } };
    contentRoot: string;
    sourceRoot: string;
    stallMs?: number;
    pollMs?: number;
    shared?: boolean;
    observation?: Pick<DownloadWatch,"isComplete" | "canWait" | "canReplace">;
    guardedResume?: () => Promise<unknown>;
  },
) {
  const { claim, client, shared } = input;
  const { ref, location, assertActive } = claim;
  const resume = shared ? undefined : input.guardedResume ?? (() => resumeDownload(client, claim));
  return completeAttachment(ctx, prefix, {
    assertCurrent: assertActive,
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
    record: seen => claim.records.observeDownload(claim.downloadId, seen),
    control: resume ? { resumeDownload:resume, whenStable: !input.guardedResume && !!client.resumeWhenStable } : undefined,
    pause: shared ? undefined : observed => pauseIfUnneeded(client, { ...claim, observed }),
    seal: shared ? undefined : () => sealCanonicalDownload(input.contentRoot, input.sourceRoot, client, ref, assertActive),
    stalled: () => false,
    inspection: () => true,
  });
}
