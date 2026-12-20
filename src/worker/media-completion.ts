import type { Access } from "../runtime/store-ports";
import type { WorkerTask, WorkerServices } from "./context";
import type { TorrentRef } from "../media/torrent-client";
import { assertActive as assertWorkerActive } from "@podible/application/capabilities";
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
export async function recoverPublishedView<Roots extends {contentRoot:string;viewRoot:string}>(ctx: WorkerTask<"transaction" | "getJsonState">, input: {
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

export function pendingProjection(ctx: WorkerTask<"itemJobs">, media:"movie"|"tv", target:number, owner:number) {
  const verifying = projection.optional().parse(ctx.publicationWait?.pending);
  const version = ctx.repo.itemJobs.store.publication(media+":"+owner,media+":"+target);
  const recordedVersion = version ? Number(version.slice(media.length+1)) : undefined;
  if (version && (!Number.isSafeInteger(recordedVersion) || version!==media+":"+recordedVersion) ||
      verifying && (verifying.acquisitionId!==owner || verifying.versionId!==recordedVersion))
    throw Error("Pending publication changed identity");
  return {verifying,recordedVersion};
}

export function plexSubscription(ctx: Pick<WorkerServices,"connectPublisher"|"onPlexChange">,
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
export async function videoPublicationInventory(ctx: Pick<WorkerServices,"publicationWait">,
  repo: Access<"movies" | "tv">["movies" | "tv"], contentRoot: string, versionId: number,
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
