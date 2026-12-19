import { watchDownloads, sealObservedDownload } from "../media/download-observation";
import { pauseIfUnneeded, type DownloadClaim } from "../media/transfer-controls";
import { readCanonicalDownload } from "../media/canonical-download";
import type { TorrentClient } from "../media/torrent-client";
import type { TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import type { Replacement } from "@podible/engine/observation";
import { assertWorkerActive, type WorkerContext } from "./context";
import { assertVideoStorage } from "../media/video-storage";
import { assertPublicationInventory, recoverCommitted, verificationWindow } from "@podible/engine/activation";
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

const projection = z.strictObject({
  acquisitionId: z.int().positive(), versionId: z.int().positive(),
  configuration: z.string().length(64), items: z.array(z.int().positive()).min(1),
  promotion: z.string().length(64).optional(),
});

export function pendingProjection(ctx: Pick<WorkerContext, "publicationWait">) {
  return projection.optional().parse(ctx.publicationWait?.pending);
}

export function plexSubscription(ctx: Pick<WorkerContext,"connectPublisher"|"onPlexChange">,
  section:string, identity:z.infer<typeof projection>, timing?:{plexAttempts?:number;plexRetryMs?:number}) {
  return {
    source:"plex:" + section, identity:projection.parse(identity),
    window:verificationWindow(Date.now(),timing?.plexAttempts,timing?.plexRetryMs),
    listen(wake:()=>void) {
      ctx.connectPublisher?.();
      return ctx.onPlexChange?.(section,wake);
    },
  };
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
  const inventory = {
    seal, read: () => fingerprint([snapshot(),proof]),
    async confirmFiles() {
      if (await physicalFileProof(files) !== proof) throw new Error("Publication files changed during verification");
    },
  };
  assertPublicationInventory(inventory);
  return inventory;
}

type CompletionContext = Pick<WorkerContext, "transferWait" | "downloadNetworkAvailable" | "onAcquisitionChange" | "assertOperationActive" | "getSettings">;

// An attachment may be shared even when the original add was exclusive.
// pauseIfUnneeded checks for new consumers under the registration lock.
export function finishAttachedDownload<S>(
  ctx: CompletionContext,
  prefix: string,
  input: {
    client: TorrentClient;
    key:string;
    completed():S|Promise<S>;
    claim: DownloadClaim & { records: { observeDownload(id: number, seen: TorrentSnapshot): void } };
    contentRoot: string;
    sourceRoot: string;
    stallMs?: number;
    shared?: boolean;
    observation?: {
      isComplete?(seen:TorrentSnapshot):boolean;
      canWait?(seen:TorrentSnapshot):boolean;
      canReplace?():Replacement | Promise<Replacement>;
    };
    guardedResume?: () => Promise<unknown>;
  },
) {
  const { claim, client, shared } = input;
  const {ref,location} = claim;
  if (!ctx.transferWait) throw Error("Transfer observation requires a worker claim");
  const assertActive = () => {
    assertWorkerActive(ctx);
    claim.assertActive();
  };
  return watchDownloads({
    completed:async () => [await input.completed()],
    ...input.observation, assertActive, online:ctx.downloadNetworkAvailable, stallMs:input.stallMs,
    wait:ctx.transferWait.location(prefix,ref,location),
    parts:[{
      key:input.key,client, ref, location, assertActive, passive:shared, guardedResume:input.guardedResume,
      record(seen:TorrentSnapshot) {
        assertActive();
        claim.records.observeDownload(claim.downloadId,seen);
        ctx.onAcquisitionChange?.();
      },
      pause:(observed:TorrentSnapshot) => pauseIfUnneeded(client,{...claim,observed}),
      seal:(row:TorrentSnapshot) => sealObservedDownload(input.contentRoot,input.sourceRoot,client,row,assertActive),
    }],
    readyForInspection:shared ? async () => {
      const plan = await readCanonicalDownload(input.contentRoot,input.sourceRoot);
      assertActive();
      if (!plan) return true;
      if (!plan.ready || plan.clientId !== ref.clientId || plan.infoHash !== ref.nativeId)
        throw new Error("Shared download reservation changed");
      return plan.sealed;
    } : undefined,
  });
}
