import { promises as fs } from "node:fs";
import { ensureRegistration, settleObservedAdd } from "@podible/engine/parts";
import path from "node:path";
import { prepareCanonicalDownload, inspectCanonicalDownload } from "./canonical-download";
import { downloadCapacityProblem } from "./download-capacity";
import { inspectMetainfo } from "./metainfo";
import type { ReuseSourceFile } from "./reuse-plan";
import { inspectIfPresent, TorrentNotFoundError, type DownloadLocation, type TorrentClient, type TorrentManifest, type TorrentRef } from "./torrent-client";
import { matchesTorrent, downloadComplete } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "./torrent-records-schema";
import { beginDownloadAdd, checkDownloadAdmission, settleDownloadAdd, withRegistrationLock, withTorrentUse } from "./torrent-use";
import { manualEffectId, runEffectId } from "../runtime/execution-effects";

type Client = Pick<TorrentClient, "id" | "ensureAdded">;

// Only an explicit not-found response proves an interrupted add did not land.
export async function observePinnedTransfer(client: Pick<TorrentClient,"id"|"inspect">, ref: TorrentRef,
  location: DownloadLocation, assertActive: () => void, files?: TorrentManifest) {
  assertActive();
  const seen = await inspectIfPresent(client,ref,files) ?? "absent";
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
export async function inspectJoin(client: Pick<TorrentClient,"id"|"inspect">, ref:TorrentRef,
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

type Layout = { rootId: string; downloadRoot: string; contentRoot: string; owner: string };
type Intent = { location: DownloadLocation; canonicalDownload?: boolean };
type Records = {
  torrent(clientId: string, hash: string): TorrentRecord | null;
  bindDownload(acquisitionId: number, ref: TorrentRef, location: DownloadLocation, offerKey: string): number;
};

export function downloadDirectory(layout: Pick<Layout,"downloadRoot"|"rootId">, location: DownloadLocation) {
  const root = path.resolve(layout.downloadRoot);
  const directory = path.resolve(root, location.relativePath);
  if (location.rootId !== layout.rootId || !directory.startsWith(root + path.sep))
    throw new Error("Download escaped its managed root");
  return directory;
}

async function prepareDownloadDirectory(layout: Omit<Layout,"owner">, location: DownloadLocation,
  options: {create:boolean; canonical:boolean; files:Download["metadata"]["files"]}) {
  const sourceRoot = downloadDirectory(layout, location);
  if (options.create) {
    await fs.mkdir(layout.downloadRoot,{recursive:true});
    if (await fs.realpath(layout.downloadRoot) !== path.resolve(layout.downloadRoot))
      throw new Error("Download root traverses a symlink");
    await fs.mkdir(sourceRoot,{recursive:true});
  }
  if (await fs.realpath(sourceRoot) !== sourceRoot) throw new Error("Download layout traverses a symlink");
  return () => downloadCapacityProblem({contentRoot:layout.contentRoot,sourceRoot,canonical:options.canonical,files:options.files});
}

// A reserved source already has a durable transfer identity and location.
// It can be reconciled even when its original descriptor is no longer available.
type ReservedSource = {
  operationId:string;
  metadata:{infoHash:string};
  intent:Intent;
  layout:Layout;
  client:Client;
  assertActive():void;
  blocked():boolean;
  observe():Promise<TorrentRef|null>;
  descriptor():Promise<Uint8Array>;
  bind(ref:TorrentRef):void;
};

export type Download = {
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
export async function commitRegistration(store:AdmissionStore, input:Omit<Parameters<typeof ensureRegistration>[0],"add"> & RegistrationHold & {
  client:Client;
  mode:"download"|"seed-only";
  location:DownloadLocation;
  metainfo():Uint8Array;
  verify?(ref:TorrentRef):Promise<void>;
  bind(ref:TorrentRef):void;
}) {
  const key = {clientId:input.identity.clientId,infoHash:input.identity.nativeId};
  if (input.client.id !== key.clientId) throw Error("Registration client changed");
  let acknowledge = "operationId" in input
    ? () => store.registrations.settleAdd(key,input.operationId,false) : input.acknowledgeExisting;
  const {ref} = await ensureRegistration({...input, add() {
    const metainfo = input.metainfo();
    if (inspectMetainfo(metainfo).infoHash !== key.infoHash)
      throw new Error("Torrent metadata changed identity before registration");
    acknowledge = store.transaction(() => {
      if ("admit" in input) return input.admit();
      const token = store.registrations.admit(key,input.operationId);
      input.pin?.();
      return () => store.registrations.release(key,token);
    });
    // Never let a client-owned record mutate the location we verify against.
    return input.client.ensureAdded({location:{...input.location},metainfo,...(input.mode==="seed-only" && {seedOnly:true})});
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
  input: Download | ReservedSource,
): Promise<Registered | { noSpace: string; reconciliation?: "absent" }
  | { skipped: true; reconciliation?: "bound" | "absent" } | BlockedRegistration> {
  const { client, intent, layout, assertActive } = input;
  const { infoHash } = input.metadata;
  const reserved = "operationId" in input;
  const library = "records" in input ? input : undefined;
  const requireReuse = library?.requireReuse;
  const pinned = reserved ? intent.location : library?.pinned;
  const observe = (location:DownloadLocation) => reserved ? input.observe()
    : inspectPinnedDownload(input,location,input.metadata);
  return withRegistrationLock({ clientId: client.id, infoHash }, async () => {
    assertActive();
    const identity = { clientId: client.id, infoHash };
    checkDownloadAdmission(store, identity);
    if (reserved) store.registrations.assertWritable(identity);
    const begin = (location: DownloadLocation) => {
      if (!reserved) return beginDownloadAdd(store,identity,layout.owner,input.acquisitionId,location.relativePath);
      const token = store.registrations.admit(identity,input.operationId);
      return () => store.registrations.release(identity,token);
    };
    const acknowledge = (location:DownloadLocation,present:boolean) => reserved
      ? store.registrations.settleAdd(identity,input.operationId,false)
      : settleDownloadAdd(store,identity,layout.owner,input.acquisitionId,location.relativePath,present);
    const bind = (ref:TorrentRef,location:DownloadLocation) => {
      if (reserved) return input.bind(ref);
      const {records,acquisitionId,offerKey,recordPick} = input;
      recordPick(ref,location,records.bindDownload(acquisitionId,ref,location,offerKey));
    };
    const settle = (ref: TorrentRef | null, location: DownloadLocation, acknowledge: () => void) => {
      assertActive();
      return store.transaction(() => settleObservedAdd({clientId:client.id,nativeId:infoHash},ref,
        seen => bind(seen,location),acknowledge));
    };
    // Eligibility gates new writes, not our responsibility for a previous
    // add. A pinned add can have succeeded even if its reply was lost.
    const reconcile = (ref: TorrentRef | null, location: DownloadLocation) =>
      settle(ref, location, () => acknowledge(location,!!ref));
    const rejected = async (observed?: TorrentRef | null): Promise<BlockedRegistration> => {
      if (!pinned) return { blocked: true };
      const ref = observed === undefined ? await observe(pinned) : observed;
      return { blocked: true, reconciliation:reconcile(ref, pinned) };
    };
    if (input.blocked()) return rejected();
    await library?.checkStorage();
    assertActive();
    // A retry is a read until the client proves the pinned add did not land.
    const reservation = library?.reservation;
    const state = reservation?.state();
    const prior = pinned ?? (state === "reclaim" ? intent.location : undefined);
    const landed = prior && await observe(prior);
    if (state === "reclaim" && !landed) throw new TorrentNotFoundError();
    if (input.blocked()) return rejected(landed);
    // The saved intent may predate another request registering this same torrent.
    const existing = library?.records.torrent(client.id, infoHash);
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
    if (library && existing && (reservation ? state === "join" : !pinned)) {
      if (await fs.realpath(sourceRoot) !== sourceRoot) throw new Error("Transfer directory changed");
      const ref = await inspectJoin(library.client,{clientId:client.id,nativeId:infoHash},location,
        layout.contentRoot,sourceRoot,library.metadata,assertActive);
      assertActive();
      const fresh = library.records.torrent(client.id,infoHash);
      if (fresh?.id !== existing.id || fresh.ownership_tag !== layout.owner || fresh.location_json !== existing.location_json)
        throw new Error("Transfer changed during inspection");
      checkDownloadAdmission(store,identity);
      if (input.blocked()) return rejected();
      if (requireReuse && (!requireReuse.eligible() || !requireReuse.mayRejoin(existing.id))) return skipPromotion();
      if (!requireReuse) settle(ref,location,() => {});
      return { ref, location, existingId:existing.id };
    }

    assertActive();
    const canonical = (!existing || !!reservation) && Boolean(intent.canonicalDownload);
    const metainfo = !reserved ? input.metainfo : landed ? undefined : await input.descriptor();
    const files = library?.metadata.files ?? (metainfo ? inspectMetainfo(metainfo).files : []);
    const capacity = await prepareDownloadDirectory(layout,location,{create:reserved ? !landed : !pinned && !reservation,canonical,files});
    let prefill: ReadonlyMap<string, ReuseSourceFile> | undefined;
    if (requireReuse && !landed) {
      if (!library || !canonical || !library.client.capabilities.pausedAdd || !library.client.capabilities.recheck)
        return skipPromotion();
      prefill = await requireReuse.plan() ?? undefined;
      if (!prefill?.size) return skipPromotion();
    }
    const { contentRoot } = layout;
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
    const plan = metainfo && await prepareCanonicalDownload({ contentRoot, sourceRoot, clientId: client.id, metainfo,
      allowCreate: canonical && !landed, prefill, assertActive: requireReuse?.assertActive ?? assertActive });
    if (canonical && !plan) throw new Error("Missing canonical download reservation");
    if (reservation) await reservation.validateTree();
    assertActive();
    if (requireReuse && !requireReuse.eligible()) return skipPromotion();
    if (input.blocked()) return rejected();
    const pin = () => {
      assertActive();
      library?.beforeAdd?.(location);
    };
    const submit = async (admitted?: () => void) => {
      // A reservation retry must hold its own retirement admission during
      // observation, independently of any other run's unresolved add.
      const observed = state === "retry" ? await observe(location) : landed;
      if (state === "retry" && observed === null) {
        const noSpace = await capacity();
        if (noSpace) return { noSpace };
      }
      const ref = await commitRegistration(store,{
        identity:{clientId:client.id,nativeId:infoHash},assertActive,
        prior:observed === undefined ? "fresh" : observed,
        acknowledgeExisting:admitted ?? (() => acknowledge(location,true)),
        admit() {
          reservation?.assertWritable();
          if (admitted) return admitted;
          pin();
          return begin(location);
        },
        client, mode:"download", location, metainfo() {
          if (library) return library.currentMetainfo();
          if (!metainfo) throw Error("Missing download descriptor");
          return metainfo;
        },
        verify:library && reservation && !observed ? async ref => {
          if (await observePinnedDownload(library.client,ref,location,assertActive,files) === "absent") throw new TorrentNotFoundError();
        } : undefined,
        bind:ref=>bind(ref,location),
      });
      return { ref, location, existingId: existing?.id ?? null,
        ...(pinned && { reconciliation: "bound" as const }) };
    };
    if (!reservation) return submit();
    const key = [reservation.admission,client.id,infoHash];
    return withTorrentUse(store,identity,submit,runEffectId(key) ?? manualEffectId(key),pin);
  });
}
