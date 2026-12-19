import { assertReadable } from "@podible/engine/observation";
import { promises as fs } from "node:fs";
import { ensureRegistration, submitParts, type PartGroup } from "@podible/engine/parts";
import path from "node:path";
import { prepareCanonicalDownload, inspectCanonicalDownload, readCanonicalDownload } from "./canonical-download";
import { downloadCapacityProblem } from "./download-capacity";
import { inspectMetainfo } from "./metainfo";
import type { ReuseSourceFile } from "./reuse-plan";
import { inspectIfPresent, TorrentNotFoundError, type DownloadLocation, type TorrentClient, type TorrentManifest, type TorrentRef } from "./torrent-client";
import { matchesTorrent, downloadComplete } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "./torrent-records-schema";
import { downloadAddId, type AdmissionStore, reservedAddId, settleRegistration, withRegistrationLock } from "./torrent-use";
import { effectCheckpoint } from "../runtime/execution-effects";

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

type Admission = {
  client: Client & Pick<TorrentClient, "capabilities" | "inspect">;
  blocked(): boolean;
  pinned?: DownloadLocation;
  records: Records;
  layout: Layout;
  intent: Intent;
  acquisitionId: number;
  offerKey: string;
  assertActive(): void;
  checkStorage?(): Promise<void>;
  // Custody can be reserved before the first daemon call. The row alone
  // then proves neither a live transfer nor permission to replace one.
  reservation?: {
    admission: string;
    assertWritable(): void;
    state(): "fresh" | "retry" | "unbound" | "join" | "reclaim";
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

export type Download = Admission & {
  allocation?: never;
  metainfo: Uint8Array;
  metadata: ReturnType<typeof inspectMetainfo>;
  currentMetainfo(): Uint8Array;
};
type DeferredDownload = Admission & {
  // The transfer identity and path are known before fetching the descriptor.
  allocation: {
    operationId:string; transferId:string; offerKey:string;
    metadata(): Download["metadata"] | null | undefined;
    admitted(): boolean;
  };
  reservation?:never;
  pinned: DownloadLocation;
  metadata:{infoHash:string};
  descriptor(): Promise<Uint8Array>;
};

export type BlockedRegistration = { blocked: true; reconciliation?: "bound" | "absent" };

type DownloadOwner = Pick<Download|DeferredDownload,"layout"|"allocation">;
function ownedBy(row:TorrentRecord, {layout,allocation}:DownloadOwner) {
  return allocation ? row.transfer_id === allocation.transferId && row.offer_key === allocation.offerKey &&
    row.ownership_tag === null && row.backend === null : row.ownership_tag === layout.owner;
}

/** Called under the registration lock. A changed binding is not evidence of absence. */
export async function inspectPinnedDownload(
  {layout,client,records,assertActive,allocation}: Pick<Download|DeferredDownload,"layout"|"client"|"assertActive"|"allocation"> &
    {records:Pick<Records,"torrent">},
  location: DownloadLocation, metadata: Download["metadata"] | DeferredDownload["metadata"],
) {
  const sourceRoot = downloadDirectory(layout,location);
  const {infoHash} = metadata;
  const descriptor = "files" in metadata ? metadata : allocation?.metadata();
  const ref = {clientId:client.id,nativeId:infoHash};
  // A preallocated identity can precede creation of both the directory
  // and metainfo. Only a definite absence can be accepted without them.
  const seen = await observePinnedTransfer(client,ref,location,assertActive,descriptor?.files);
  if (allocation && seen === "absent") return null;
  if (await fs.realpath(sourceRoot) !== sourceRoot) throw new Error("Interrupted registration directory changed");
  if (seen !== "absent") {
    if (!descriptor || descriptor.infoHash !== infoHash) throw Error("Missing registration metadata");
    if (seen.seedOnly && !allocation) throw Error("Interrupted registration changed identity or layout");
    if (seen.integrityError) throw Error("Unverified registration files");
    assertReadable(seen);
    if (allocation) {
      const plan = await inspectCanonicalDownload({contentRoot:layout.contentRoot,sourceRoot,clientId:client.id,metadata:descriptor,assertActive});
      if (!plan || seen.sizeBytes !== plan.files.reduce((n,file)=>n+file.size,0)) throw Error("Unverified transfer ownership");
      if (!!seen.seedOnly !== plan.sealed || (seen.seedOnly && !downloadComplete(seen))) throw Error("Transfer mode changed");
    }
  }
  assertActive();
  const existing = records.torrent(client.id,infoHash);
  if (allocation && !existing && !allocation.admitted()) throw Error("Missing original download admission");
  if (existing && !ownedBy(existing,{layout,allocation}))
    throw Error("Unverified transfer ownership");
  if (existing && (downloadDirectory(layout,torrentLocation(JSON.parse(existing.location_json))) !== sourceRoot ||
      (allocation && existing.location_json !== JSON.stringify(location))))
    throw new Error("Interrupted registration moved");
  return seen === "absent" ? null : ref;
}

// Pin and protect the same operation before dispatch or an uncertain retry.
// A lost reply keeps that hold. Binding and release commit together.
function holdRegistration(store:AdmissionStore, key:{clientId:string;infoHash:string}, operationId:string, pin?:()=>void) {
  return store.transaction(() => {
    effectCheckpoint();
    const token = store.registrations.admit(key,operationId);
    pin?.();
    return token;
  });
}

export async function commitRegistration(store:AdmissionStore, input:Omit<Parameters<typeof ensureRegistration>[0],"add"> & {
  operationId:string;
  pin?():void;
  requirePriorHold?:boolean;
  client:Client;
  mode:"download"|"seed-only";
  location:DownloadLocation;
  metainfo():Uint8Array;
  verify?(ref:TorrentRef):Promise<void>;
  bind(ref:TorrentRef):void;
}) {
  const key = {clientId:input.identity.clientId,infoHash:input.identity.nativeId};
  if (input.client.id !== key.clientId) throw Error("Registration client changed");
  let token: string | undefined;
  const {ref} = await ensureRegistration({...input, add() {
    const metainfo = input.metainfo();
    if (inspectMetainfo(metainfo).infoHash !== key.infoHash)
      throw new Error("Torrent metadata changed identity before registration");
    token = holdRegistration(store,key,input.operationId,input.pin);
    // Never let a client-owned record mutate the location we verify against.
    return input.client.ensureAdded({location:{...input.location},metainfo,...(input.mode==="seed-only" && {seedOnly:true})});
  }});
  if (input.verify) await input.verify(ref);
  settleRegistration(store,key,ref,{
    operationId:input.operationId,token,requirePriorHold:input.requirePriorHold,
    bind(seen) { input.assertActive(); return input.bind(seen); },
  });
  return ref;
}

type Registered = { ref: TorrentRef; location: DownloadLocation; existingId: number | null; reconciliation?: "bound" };

export type DownloadStep<R> = {result:R} | {
  download: Download | DeferredDownload;
  registered(receipt:Registered):R;
  reject(reason:"blocked"|"capacity"|"reuse", proof?:"bound"|"absent", detail?:string):R;
};

export type DownloadGroup<P,R> = PartGroup<P,R> & {
  prepare(part:P,index:number,assertCurrent:()=>void):DownloadStep<R> | Promise<DownloadStep<R>>;
};

export function submitDownloads<P,R>(store:AdmissionStore, group:DownloadGroup<P,R>) {
  return submitParts<P,R>({
    ...group,
    async submit(part,index,assertCurrent) {
      const step = await group.prepare(part,index,assertCurrent);
      if ("result" in step) return step.result;
      const {download} = step;
      // Keep the slot guard live through lock acquisition, inspection and
      // the binding transaction. Only binding may advance this reservation.
      const receipt = await registerLibraryDownload(store,{
        ...download,
        assertActive() { download.assertActive(); assertCurrent(); },
        recordPick(...args) {
          assertCurrent();
          download.recordPick(...args);
        },
      });
      if ("blocked" in receipt) return step.reject("blocked",receipt.reconciliation);
      if ("noSpace" in receipt) return step.reject("capacity",receipt.reconciliation,receipt.noSpace);
      if ("skipped" in receipt) {
        if (!download.requireReuse) throw new Error("Unexpected promotion receipt");
        return step.reject("reuse",receipt.reconciliation);
      }
      return step.registered(receipt);
    },
  });
}

/** Serialize the ownership check, layout, daemon add and binding, never the transfer itself. */
export function registerLibraryDownload(
  store: AdmissionStore,
  input: Download | DeferredDownload,
): Promise<Registered | { noSpace: string; reconciliation?: "absent" }
  | { skipped: true; reconciliation?: "bound" | "absent" } | BlockedRegistration> {
  const { client, intent, layout, assertActive } = input;
  const { infoHash } = input.metadata;
  const {allocation,requireReuse,pinned,reservation,records} = input;
  const observe = (location:DownloadLocation) => inspectPinnedDownload(input,location,input.metadata);
  return withRegistrationLock({ clientId: client.id, infoHash }, async () => {
    assertActive();
    const identity = { clientId: client.id, infoHash };
    store.registrations.assertWritable(identity);
    const operation = (location:DownloadLocation) => {
      if (allocation) return allocation.operationId;
      if (!reservation) return downloadAddId(identity,layout.owner,input.acquisitionId,location.relativePath);
      return reservedAddId(identity,reservation.admission);
    };
    const bind = (ref:TorrentRef,location:DownloadLocation) => {
      const {records,acquisitionId,offerKey,recordPick} = input;
      recordPick(ref,location,records.bindDownload(acquisitionId,ref,location,offerKey));
    };
    // Eligibility gates new writes, not our responsibility for a previous
    // add. A pinned add can have succeeded even if its reply was lost.
    const reconcile = (ref: TorrentRef | null, location: DownloadLocation) => {
      assertActive();
      return settleRegistration(store,identity,ref,{
        operationId:operation(location),requirePriorHold:!allocation,
        bind:seen => bind(seen,location),
      });
    };
    const rejected = async (observed?: TorrentRef | null): Promise<BlockedRegistration> => {
      if (!pinned) return { blocked: true };
      const ref = observed === undefined ? await observe(pinned) : observed;
      return { blocked: true, reconciliation:reconcile(ref, pinned) };
    };
    if (input.blocked()) return rejected();
    await input.checkStorage?.();
    assertActive();
    // A retry is a read until the client proves the pinned add did not land.
    const state = reservation?.state();
    const prior = pinned ?? (state === "reclaim" ? intent.location : undefined);
    const landed = prior && await observe(prior);
    if (state === "reclaim" && !landed) throw new TorrentNotFoundError();
    if (input.blocked()) return rejected(landed);
    // The saved intent may predate another request registering this same torrent.
    const existing = records.torrent(client.id, infoHash);
    if (reservation && !existing) throw new Error("Missing reserved transfer");
    if (existing && !ownedBy(existing,input)) {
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
    if (existing && !input.allocation && (reservation ? state === "join" : !pinned)) {
      if (await fs.realpath(sourceRoot) !== sourceRoot) throw new Error("Transfer directory changed");
      const ref = await inspectJoin(client,{clientId:client.id,nativeId:infoHash},location,
        layout.contentRoot,sourceRoot,input.metadata,assertActive);
      assertActive();
      const fresh = records.torrent(client.id,infoHash);
      if (fresh?.id !== existing.id || fresh.ownership_tag !== layout.owner || fresh.location_json !== existing.location_json)
        throw new Error("Transfer changed during inspection");
      store.registrations.assertWritable(identity);
      if (input.blocked()) return rejected();
      if (requireReuse && (!requireReuse.eligible() || !requireReuse.mayRejoin(existing.id))) return skipPromotion();
      if (!requireReuse) store.transaction(() => bind(ref,location));
      return { ref, location, existingId:existing.id };
    }

    assertActive();
    const canonical = (!existing || !!reservation) && Boolean(intent.canonicalDownload);
    const metainfo = "metainfo" in input ? input.metainfo : landed ? undefined : await input.descriptor();
    const files = !input.allocation ? input.metadata.files : metainfo ? inspectMetainfo(metainfo).files : [];
    const capacity = await prepareDownloadDirectory(layout,location,{create:allocation ? !landed : !pinned && !reservation,canonical,files});
    let prefill: ReadonlyMap<string, ReuseSourceFile> | undefined;
    if (requireReuse && !landed) {
      if (!canonical || !client.capabilities.pausedAdd || !client.capabilities.recheck)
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
    const plan = metainfo ? await prepareCanonicalDownload({ contentRoot, sourceRoot, clientId: client.id, metainfo,
      allowCreate: canonical && !landed, prefill, assertActive: requireReuse?.assertActive ?? assertActive })
      : canonical ? await readCanonicalDownload(contentRoot,sourceRoot) : null;
    if (canonical && (!plan?.ready || plan.clientId !== client.id || plan.infoHash !== infoHash)) throw new Error("Missing canonical download reservation");
    if (reservation) await reservation.validateTree();
    assertActive();
    if (requireReuse && !requireReuse.eligible()) return skipPromotion();
    if (input.blocked()) return rejected();
    const pin = () => {
      assertActive();
      input.beforeAdd?.(location);
    };
    const operationId = operation(location);
    // An unbound reservation can become an orphan while we inspect it.
    // Protect that gap with the same operation ID as any eventual dispatch.
    if (state === "unbound") holdRegistration(store,identity,operationId,pin);
    const retry = state === "retry" || state === "unbound";
    const observed = retry ? await observe(location) : landed;
    if (retry && observed === null) {
      const noSpace = await capacity();
      if (noSpace) {
        assertActive();
        reconcile(null,location);
        return { noSpace };
      }
    }
    reservation?.assertWritable();
    const ref = await commitRegistration(store,{
      identity:{clientId:client.id,nativeId:infoHash},assertActive,
      prior:observed === undefined ? "fresh" : observed,
      operationId,pin:state === "unbound" ? undefined : pin,requirePriorHold:state === "unbound" || (!allocation && !reservation),
      client, mode:"download", location, metainfo() {
        if ("currentMetainfo" in input) return input.currentMetainfo();
        if (!metainfo) throw Error("Missing download descriptor");
        return metainfo;
      },
      verify:reservation && !observed ? async ref => {
        if (await observePinnedDownload(client,ref,location,assertActive,files) === "absent") throw new TorrentNotFoundError();
      } : undefined,
      bind(ref) {
        // An existing reservation may still need a custody handoff. Commit
        // it with the binding, never while inspecting an uncertain transfer.
        if (reservation && observed && state !== "unbound") pin();
        return bind(ref,location);
      },
    });
    return { ref, location, existingId: existing?.id ?? null,
      ...(pinned && { reconciliation: "bound" as const }) };
  });
}
