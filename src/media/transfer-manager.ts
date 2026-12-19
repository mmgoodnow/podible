import { promises as fs } from "node:fs";
import { ensureRegistration, settleObservedAdd } from "@podible/engine/parts";
import path from "node:path";
import { prepareCanonicalDownload, inspectCanonicalDownload } from "./canonical-download";
import { downloadCapacityProblem } from "./download-capacity";
import { inspectMetainfo } from "./metainfo";
import type { ReuseSourceFile } from "./reuse-plan";
import { TorrentNotFoundError, type DownloadLocation, type TorrentClient, type TorrentManifest, type TorrentRef } from "./torrent-client";
import { matchesTorrent, downloadComplete } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "./torrent-records-schema";
import { beginDownloadAdd, checkDownloadAdmission, settleDownloadAdd, withRegistrationLock, withTorrentUse } from "./torrent-use";
import { manualEffectId, runEffectId } from "../runtime/execution-effects";

type Client = Pick<TorrentClient, "id" | "ensureAdded">;

// Only an explicit not-found response proves an interrupted add did not land.
export async function observePinnedTransfer(client: Pick<TorrentClient,"inspect">, ref: TorrentRef,
  location: DownloadLocation, assertActive: () => void, files?: TorrentManifest) {
  assertActive();
  const seen = await client.inspect(ref,files).catch(error => {
    if (error instanceof TorrentNotFoundError) return "absent" as const;
    throw error;
  });
  assertActive();
  if (seen !== "absent" && (!seen || !matchesTorrent(seen,ref,location)))
    throw new Error("Interrupted registration changed identity or layout");
  return seen;
}
export async function observePinnedDownload(...args: Parameters<typeof observePinnedTransfer>) {
  const seen = await observePinnedTransfer(...args);
  if (seen !== "absent" && seen.seedOnly) throw new Error("Interrupted registration changed identity or layout");
  return seen;
}
// Joining is read-only. A finished download may now be seed-only, but a
// seed by itself does not establish that the library owns complete files.
export async function inspectJoin(client: Pick<TorrentClient,"inspect">, ref:TorrentRef,
  location:DownloadLocation, contentRoot:string, sourceRoot:string, metadata:Download["metadata"], active:()=>void) {
  const plan = await inspectCanonicalDownload({contentRoot,sourceRoot,clientId:ref.clientId,metadata,assertActive:active});
  const seen = await observePinnedTransfer(client,ref,location,active,metadata.files);
  if (seen === "absent") throw new TorrentNotFoundError();
  if (seen.seedOnly) {
    if (!downloadComplete(seen) || !plan?.ready || !plan.sealed || plan.clientId !== ref.clientId || plan.infoHash !== ref.nativeId)
      throw new Error("Cannot join a seed-only registration without a sealed download");
  }
  return ref;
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
  // Custody can be reserved before the first daemon call. The row alone
  // then proves neither a live transfer nor permission to replace one.
  reservation?: {
    admission: string;
    assertWritable(): void;
    state(): "fresh" | "retry" | "join" | "reclaim";
    validateTree(): Promise<void>;
  };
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

type AdmissionStore = Parameters<typeof beginDownloadAdd>[0];

// Under the registration lock, admit only a new send. Keep that hold through
// any lost reply or failed verification. Binding and release commit together.
type RegistrationHold = {operationId:string; pin?():void} | {
  admit():()=>void;
  acknowledgeExisting():void;
};
export async function commitRegistration(store:AdmissionStore, input:Parameters<typeof ensureRegistration>[0] & RegistrationHold & {
  verify?(ref:TorrentRef):Promise<void>;
  bind(ref:TorrentRef):void;
}) {
  const key = {clientId:input.identity.clientId,infoHash:input.identity.nativeId};
  let acknowledge = "operationId" in input
    ? () => store.registrations.settleAdd(key,input.operationId,false) : input.acknowledgeExisting;
  const {ref} = await ensureRegistration({...input, add() {
    acknowledge = store.transaction(() => {
      if ("admit" in input) return input.admit();
      const token = store.registrations.admit(key,input.operationId);
      input.pin?.();
      return () => store.registrations.release(key,token);
    });
    return input.add();
  }});
  if (input.verify) await input.verify(ref);
  store.transaction(() => {
    input.assertActive();
    input.bind(ref);
    acknowledge();
  });
  return ref;
}

type Registered = { ref: TorrentRef; location: DownloadLocation; existingId: number | null; reconciliation?: "bound" };

/** Serialize the ownership check, layout, daemon add and binding, never the transfer itself. */
export function registerLibraryDownload(
  store: AdmissionStore,
  input: Download,
): Promise<Registered | { noSpace: string; reconciliation?: "absent" }
  | { skipped: true; reconciliation?: "bound" | "absent" } | BlockedRegistration> {
  const { client, records, intent, layout, requireReuse, assertActive, pinned } = input;
  const { infoHash, files } = input.metadata;
  return withRegistrationLock({ clientId: client.id, infoHash }, async () => {
    assertActive();
    const identity = { clientId: client.id, infoHash };
    checkDownloadAdmission(store, identity);
    const begin = (location: DownloadLocation) =>
      beginDownloadAdd(store,identity,layout.owner,input.acquisitionId,location.relativePath);
    const settle = (ref: TorrentRef | null, location: DownloadLocation, acknowledge: () => void) => {
      assertActive();
      return store.transaction(() => settleObservedAdd({clientId:client.id,nativeId:infoHash},ref,
        seen => records.bindDownload(input.acquisitionId,seen,location,input.offerKey),
        result => {
          if (result.kind === "bound") input.recordPick(result.ref,location,result.binding);
          acknowledge();
        }));
    };
    // Eligibility gates new writes, not our responsibility for a previous
    // add. A pinned add can have succeeded even if its reply was lost.
    const reconcile = (ref: TorrentRef | null, location: DownloadLocation) =>
      settle(ref, location, () =>
        settleDownloadAdd(store, identity, layout.owner, input.acquisitionId, location.relativePath, !!ref));
    const rejected = async (observed?: TorrentRef | null): Promise<BlockedRegistration> => {
      if (!pinned) return { blocked: true };
      const ref = observed === undefined ? await inspectPinnedDownload(input, pinned, input.metadata) : observed;
      return { blocked: true, reconciliation:reconcile(ref, pinned) };
    };
    if (input.blocked()) return rejected();
    await input.checkStorage();
    assertActive();
    // A retry is a read until the client proves the pinned add did not land.
    const reservation = input.reservation;
    const state = reservation?.state();
    const prior = pinned ?? (state === "reclaim" ? intent.location : undefined);
    const landed = prior && await inspectPinnedDownload(input, prior, input.metadata);
    if (state === "reclaim" && !landed) throw new TorrentNotFoundError();
    if (input.blocked()) return rejected(landed);
    // The saved intent may predate another request registering this same torrent.
    const existing = records.torrent(client.id, infoHash);
    if (reservation && !existing) throw new Error("Missing reserved transfer");
    if (existing && existing.ownership_tag !== layout.owner) {
      if (requireReuse && !pinned) return { skipped: true } as const;
      throw new Error("Torrent ownership conflicts with another domain");
    }
    const location = existing ? torrentLocation(JSON.parse(existing.location_json)) : intent.location;
    const expected = reservation ? intent.location : pinned;
    if (expected && (location.rootId !== expected.rootId || location.relativePath !== expected.relativePath))
      throw new Error("Registration moved before reconciliation");
    const skipPromotion = () => {
      if (!pinned || landed === undefined) return { skipped: true } as const;
      return { skipped: true, reconciliation:reconcile(landed, pinned) } as const;
    };
    if (requireReuse && (!requireReuse.eligible() || existing && !requireReuse.mayRejoin(existing.id)))
      return skipPromotion();
    const sourceRoot = downloadDirectory(layout, location);
    // A different consumer can already own a paused transfer. Never use
    // ensureAdded as a read: some clients resume a duplicate on add.
    if (existing && (reservation ? state === "join" : !pinned)) {
      if (await fs.realpath(sourceRoot) !== sourceRoot) throw new Error("Transfer directory changed");
      const ref = await inspectJoin(client,{clientId:client.id,nativeId:infoHash},location,
        layout.contentRoot,sourceRoot,input.metadata,assertActive);
      assertActive();
      const fresh = records.torrent(client.id,infoHash);
      if (fresh?.id !== existing.id || fresh.ownership_tag !== layout.owner || fresh.location_json !== existing.location_json)
        throw new Error("Transfer changed during inspection");
      checkDownloadAdmission(store,identity);
      if (input.blocked()) return rejected();
      if (requireReuse && (!requireReuse.eligible() || !requireReuse.mayRejoin(existing.id))) return skipPromotion();
      if (!requireReuse) settle(ref,location,() => {});
      return { ref, location, existingId:existing.id };
    }

    assertActive();
    if (!pinned && !reservation) await fs.mkdir(sourceRoot, { recursive: true });
    if (await fs.realpath(sourceRoot) !== sourceRoot)
      throw new Error("Download layout traverses a symlink");
    const canonical = (!existing || !!reservation) && Boolean(intent.canonicalDownload);
    let prefill: ReadonlyMap<string, ReuseSourceFile> | undefined;
    if (requireReuse && !landed) {
      if (!canonical || !client.capabilities.pausedAdd || !client.capabilities.recheck)
        return skipPromotion();
      prefill = await requireReuse.plan() ?? undefined;
      if (!prefill?.size) return skipPromotion();
    }
    const { contentRoot } = layout;
    const capacity = () => downloadCapacityProblem({ contentRoot, sourceRoot, canonical, files });
    if ((!existing || state === "fresh") && !landed) {
      const noSpace = await capacity();
      if (noSpace) {
        if (!pinned || landed !== null) return { noSpace };
        reconcile(null, pinned);
        return { noSpace, reconciliation: "absent" } as const;
      }
    }
    assertActive();
    if (requireReuse && !requireReuse.eligible()) return skipPromotion();
    if (input.blocked()) return rejected(landed);
    const plan = await prepareCanonicalDownload({ contentRoot, sourceRoot, clientId: client.id, metainfo: input.metainfo,
      allowCreate: canonical && !landed, prefill, assertActive: requireReuse?.assertActive ?? assertActive });
    if (canonical && !plan) throw new Error("Missing canonical download reservation");
    if (reservation) await reservation.validateTree();
    assertActive();
    if (requireReuse && !requireReuse.eligible()) return skipPromotion();
    if (input.blocked()) return rejected();
    const pin = () => {
      assertActive();
      input.beforeAdd?.(location);
    };
    const submit = async (admitted?: () => void) => {
      // A reservation retry must hold its own retirement admission during
      // observation, independently of any other run's unresolved add.
      const observed = state === "retry" ? await inspectPinnedDownload(input, location, input.metadata) : landed;
      if (state === "retry" && observed === null) {
        const noSpace = await capacity();
        if (noSpace) return { noSpace };
      }
      const ref = await commitRegistration(store,{
        identity:{clientId:client.id,nativeId:infoHash},assertActive,
        prior:observed === undefined ? "fresh" : observed,
        acknowledgeExisting:admitted ?? (() => settleDownloadAdd(store,identity,layout.owner,input.acquisitionId,location.relativePath,true)),
        admit() {
          reservation?.assertWritable();
          if (admitted) return admitted;
          pin();
          return begin(location);
        },
        add:()=>registerTransfer(client, {mode:"download",infoHash,location,metainfo:input.currentMetainfo()}),
        verify:reservation && !observed ? async ref => {
          if (await observePinnedDownload(client,ref,location,assertActive,files) === "absent") throw new TorrentNotFoundError();
        } : undefined,
        bind:ref=>input.recordPick(ref,location,records.bindDownload(input.acquisitionId,ref,location,input.offerKey)),
      });
      return { ref, location, existingId: existing?.id ?? null,
        ...(pinned && { reconciliation: "bound" as const }) };
    };
    if (!reservation) return submit();
    const key = [reservation.admission,client.id,infoHash];
    return withTorrentUse(store,identity,submit,runEffectId(key) ?? manualEffectId(key),pin);
  });
}
