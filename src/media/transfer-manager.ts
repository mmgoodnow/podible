import { promises as fs } from "node:fs";
import path from "node:path";
import { prepareCanonicalDownload } from "./canonical-download";
import { downloadCapacityProblem } from "./download-capacity";
import { inspectMetainfo } from "./metainfo";
import type { ReuseSourceFile } from "./reuse-plan";
import { TorrentNotFoundError, type DownloadLocation, type TorrentClient, type TorrentManifest, type TorrentRef } from "./torrent-client";
import { matchesTorrent } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "./torrent-records-schema";
import { beginDownloadAdd, checkDownloadAdmission, withRegistrationLock } from "./torrent-use";

type Client = Pick<TorrentClient, "id" | "ensureAdded">;

// Only an explicit not-found response proves an interrupted add did not land.
export async function observePinnedDownload(client: Pick<TorrentClient,"inspect">, ref: TorrentRef,
  location: DownloadLocation, assertActive: () => void, files?: TorrentManifest) {
  assertActive();
  const seen = await client.inspect(ref,files).catch(error => {
    if (error instanceof TorrentNotFoundError) return "absent" as const;
    throw error;
  });
  assertActive();
  if (seen !== "absent" && (!seen || seen.seedOnly || !matchesTorrent(seen,ref,location)))
    throw new Error("Interrupted registration changed identity or layout");
  return seen;
}
type Registration = {
  mode: "download" | "seed-only";
  infoHash: string;
  location: DownloadLocation;
  metainfo: Uint8Array;
};

/** All adds, including migration and seed-only registrations, cross this boundary. */
export async function registerTransfer(client: Client, input: Registration): Promise<TorrentRef> {
  const { metainfo, location, infoHash } = input;
  if (inspectMetainfo(metainfo).infoHash !== infoHash)
    throw new Error("Torrent metadata changed identity before registration");
  const ref = await client.ensureAdded({
    location, metainfo, ...(input.mode === "seed-only" ? { seedOnly: true } : {}),
  });
  if (ref.clientId !== client.id || ref.nativeId !== infoHash)
    throw new Error("Torrent client returned another torrent identity");
  return ref;
}

type Layout = { rootId: string; downloadRoot: string; contentRoot: string; owner: string };
type Intent = { location: DownloadLocation; canonicalDownload?: boolean };
type Records = {
  torrent(clientId: string, hash: string): TorrentRecord | null;
  bindDownload(acquisitionId: number, ref: TorrentRef, location: DownloadLocation, offerKey: string): number;
};

export function downloadDirectory(layout: Layout, location: DownloadLocation) {
  const root = path.resolve(layout.downloadRoot);
  const directory = path.resolve(root, location.relativePath);
  if (location.rootId !== layout.rootId || !directory.startsWith(root + path.sep))
    throw new Error("Download escaped its managed root");
  return directory;
}

type Download = {
  client: Client & Pick<TorrentClient, "capabilities" | "inspect">;
  blocked(): boolean;
  pinned?: DownloadLocation;
  records: Records;
  layout: Layout;
  intent: Intent;
  acquisitionId: number;
  offerKey: string;
  metainfo: Uint8Array;
  metadata: ReturnType<typeof inspectMetainfo>;
  currentMetainfo(): Uint8Array;
  assertActive(): void;
  checkStorage(): Promise<void>;
  beforeAdd?(location: DownloadLocation): void;
  recordPick(ref: TorrentRef, location: DownloadLocation, downloadId: number): void;
  // An upgrade built from existing files must never silently become a full download.
  requireReuse?: {
    eligible(): boolean;
    mayRejoin(downloadId: number): boolean;
    assertActive(): void;
    plan(): Promise<ReadonlyMap<string, ReuseSourceFile> | null>;
  };
};

export type BlockedRegistration = { blocked: true; reconciliation?: "bound" | "absent" };

/** Called under the registration lock. A changed binding is not evidence of absence. */
export async function inspectPinnedDownload(
  { layout, client, records, assertActive }: Pick<Download,"layout"|"client"|"records"|"assertActive">,
  location: DownloadLocation, { infoHash, files }: Download["metadata"],
) {
  const sourceRoot = downloadDirectory(layout,location);
  if (await fs.realpath(sourceRoot) !== sourceRoot) throw new Error("Interrupted registration directory changed");
  const ref = { clientId:client.id, nativeId:infoHash };
  const seen = await observePinnedDownload(client,ref,location,assertActive,files);
  const existing = records.torrent(client.id,infoHash);
  if (existing && existing.ownership_tag !== layout.owner)
    throw new Error("Torrent ownership conflicts with another domain");
  if (existing && downloadDirectory(layout,torrentLocation(JSON.parse(existing.location_json))) !== sourceRoot)
    throw new Error("Interrupted registration moved");
  return seen === "absent" ? null : ref;
}

type Registered = { ref: TorrentRef; location: DownloadLocation; existingId: number | null; reconciliation?: "bound" };

/** Serialize the ownership check, layout, daemon add and binding, never the transfer itself. */
export function registerLibraryDownload(
  store: Parameters<typeof beginDownloadAdd>[0],
  input: Download,
): Promise<Registered | { noSpace: string } | { skipped: true } | BlockedRegistration> {
  const { client, records, intent, layout, requireReuse, assertActive } = input;
  const { infoHash, files } = input.metadata;
  return withRegistrationLock({ clientId: client.id, infoHash }, async () => {
    assertActive();
    const identity = { clientId: client.id, infoHash };
    checkDownloadAdmission(store, identity);
    const begin = (location: DownloadLocation) =>
      beginDownloadAdd(store,identity,layout.owner,input.acquisitionId,location.relativePath);
    const settle = (ref: TorrentRef | null, location: DownloadLocation, acknowledge: () => void) => {
      assertActive();
      store.transaction(() => {
        if (ref) {
          const id = records.bindDownload(input.acquisitionId,ref,location,input.offerKey);
          input.recordPick(ref,location,id);
        }
        acknowledge();
      });
    };
    // Eligibility gates new writes, not our responsibility for a previous
    // add. A pinned add can have succeeded even if its reply was lost.
    const rejected = async (): Promise<BlockedRegistration> => {
      const location = input.pinned;
      if (location) {
        const ref = await inspectPinnedDownload(input,location,input.metadata);
        settle(ref, location, begin(location));
        return { blocked: true, reconciliation: ref ? "bound" : "absent" };
      }
      return { blocked: true };
    };
    if (input.blocked()) return rejected();
    await input.checkStorage();
    assertActive();
    if (input.blocked()) return rejected();
    // The saved intent may predate another request registering this same torrent.
    const existing = records.torrent(client.id, infoHash);
    if (requireReuse && (!requireReuse.eligible() || existing &&
      (existing.ownership_tag !== layout.owner || !requireReuse.mayRejoin(existing.id))))
      return { skipped: true } as const;
    if (existing && existing.ownership_tag !== layout.owner)
      throw new Error("Torrent ownership conflicts with another domain");
    const location = existing ? torrentLocation(JSON.parse(existing.location_json)) : intent.location;
    const sourceRoot = downloadDirectory(layout, location);
    if (existing && requireReuse)
      return { ref: { clientId: existing.client_id, nativeId: existing.native_id }, location, existingId: existing.id };

    await fs.mkdir(sourceRoot, { recursive: true });
    if (await fs.realpath(sourceRoot) !== sourceRoot)
      throw new Error("Download layout traverses a symlink");
    const canonical = !existing && Boolean(intent.canonicalDownload);
    let prefill: ReadonlyMap<string, ReuseSourceFile> | undefined;
    if (requireReuse) {
      if (!canonical || !client.capabilities.pausedAdd || !client.capabilities.recheck)
        return { skipped: true } as const;
      prefill = await requireReuse.plan() ?? undefined;
      if (!prefill?.size) return { skipped: true } as const;
    }
    const { contentRoot } = layout;
    if (!existing) {
      const noSpace = await downloadCapacityProblem({ contentRoot, sourceRoot, canonical, files });
      if (noSpace) return { noSpace };
    }
    await prepareCanonicalDownload({ contentRoot, sourceRoot, clientId: client.id, metainfo: input.metainfo,
      allowCreate: canonical, prefill, assertActive: requireReuse?.assertActive ?? assertActive });
    assertActive();
    if (requireReuse && !requireReuse.eligible()) return { skipped: true } as const;
    if (input.blocked()) return rejected();
    const acknowledge = store.transaction(() => {
      assertActive();
      input.beforeAdd?.(location);
      return begin(location);
    });
    const ref = await registerTransfer(client, {
      mode: "download", infoHash, location, metainfo: input.currentMetainfo(),
    });
    settle(ref,location,acknowledge);
    return { ref, location, existingId: existing?.id ?? null,
      ...(input.pinned && { reconciliation: "bound" as const }) };
  });
}
