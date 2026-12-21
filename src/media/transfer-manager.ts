import type { RejectedRelease } from "@podible/engine/acquisition";
import { assertReadable } from "@podible/engine/observation";
import { promises as fs } from "node:fs";
import { ensureRegistration, registrationCustody, submitParts, type PartGroup } from "@podible/engine/parts";
import path from "node:path";
import { prepareCanonicalDownload, inspectCanonicalDownload } from "./canonical-download";
import { downloadCapacityProblem } from "./download-capacity";
import { inspectMetainfo } from "./metainfo";
import type { ReuseSourceFile } from "./reuse-plan";
import { inspectIfPresent, TorrentNotFoundError, type DownloadLocation, type TorrentClient, type TorrentManifest, type TorrentRef, type TorrentSnapshot } from "./torrent-client";
import { matchesTorrent, downloadComplete } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "@podible/lifecycle/registration";
import { downloadAddId, type AdmissionStore, reservedAddId, settleRegistration, withRegistrationLock } from "./torrent-use";
import { effectCheckpoint } from "../runtime/execution-effects";
type Client = Pick<TorrentClient, "id" | "ensureAdded">;

type Add = Parameters<Client["ensureAdded"]>[0];
type Approval = {operationId:string; token:string; ref:TorrentRef; location:DownloadLocation};
// A durable hold protects a possibly lost reply. It is not permission for a
// handler to send another add. Only the manager's exact dispatch can use it.
const dispatches = new WeakMap<Add, {client:Client; approval:Approval}>();

export function scopedDownloadClient(client:Admission["client"], scope:{
  active():void;
  approve(dispatch:Approval):void;
  inspect?(ref:TorrentRef):void;
}):Admission["client"] {
  const {id,capabilities:{pausedAdd,recheck,canonicalDownloads}} = client;
  return {
    id,capabilities:{pausedAdd,recheck,canonicalDownloads},
    async inspect({clientId,nativeId},files) {
      scope.active();
      if (clientId !== id || client.id !== id) throw Error("Registration client changed");
      const ref = {clientId,nativeId};
      scope.inspect?.(ref);
      try { return await client.inspect(ref,files); }
      finally { scope.active(); }
    },
    ensureAdded:async function ensureAdded(input) {
      scope.active();
      const dispatch = dispatches.get(input);
      if (!dispatch || dispatch.client.ensureAdded !== ensureAdded || input.seedOnly ||
          dispatch.approval.ref.clientId !== id || client.id !== id)
        throw Error("Missing approved download dispatch");
      dispatches.delete(input);
      const {approval} = dispatch;
      scope.approve(approval);
      try { return await client.ensureAdded({location:{...approval.location},metainfo:input.metainfo}); }
      finally { scope.active(); }
    },
  };
}

export function requireDownloadClient(client:Pick<TorrentClient,"sealDownload" | "inspectGroup"> & {
  capabilities:Pick<TorrentClient["capabilities"],"canonicalDownloads" | "pausedAdd">;
}, count:number) {
  if (!client.capabilities.canonicalDownloads || !client.capabilities.pausedAdd ||
      !client.sealDownload || (count > 1 && !client.inspectGroup))
    throw Error("Client cannot safely register this download");
}

export type DownloadDescriptor = {bytes:Uint8Array; metadata:ReturnType<typeof inspectMetainfo>};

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
type Layout = { rootId: string; downloadRoot: string; contentRoot: string; owner: string;
  assigned?: { transferId:string; offerKey:string } };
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

type Admission<R = void> = {
  client: Client & Pick<TorrentClient, "inspect"> & {
    capabilities: Pick<TorrentClient["capabilities"], "canonicalDownloads" | "pausedAdd" | "recheck">;
  };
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
    evidence(): {prior:boolean; shared:boolean; consumers:number; sameOwner:boolean};
    validateTree(): Promise<void>;
  };
  beforeAdd?(location: DownloadLocation): void;
  recordPick(ref: TorrentRef, location: DownloadLocation, downloadId: number, restored: boolean): R;
  // An upgrade built from existing files must never silently become a full download.
  requireReuse?: {
    eligible(): boolean;
    mayRejoin(downloadId: number): boolean;
    assertActive(): void;
    plan(): Promise<ReadonlyMap<string, ReuseSourceFile> | null>;
  };
};

export type Download<R = void> = Admission<R> & {
  selection?: never;
  metainfo: Uint8Array;
  metadata: ReturnType<typeof inspectMetainfo>;
  currentMetainfo(): Uint8Array;
};
type SelectionPin = {
  operationId:string;
  metadata(): Download["metadata"] | null | undefined;
  admitted():boolean;
};
type DeferredDownload<R = void> = Admission<R> & {
  // The transfer identity and path are known before fetching the descriptor.
  selection:SelectionPin;
  reservation?:never;
  pinned: DownloadLocation;
  metadata:{infoHash:string};
  descriptor(): Promise<DownloadDescriptor>;
};

// A selected live pack already has approved membership. No descriptor
// loader or fallback dispatch is available if the pinned writer is gone.
export type Join<R = void> = Admission<R> & {
  join: {downloadId:number;ref:TorrentRef; completed?:{
    accepts(seen:TorrentSnapshot):boolean;
    verifyFiles():Promise<boolean>;
    record(seen:TorrentSnapshot):void;
  }};
  metadata:{infoHash:string;files:TorrentManifest};
  reservation?:never;
  selection?:never;
  requireReuse?:never;
  pinned?:never;
};

export type BlockedRegistration = { blocked: true; reconciliation?: "bound" | "absent" };

function ownedBy(row:TorrentRecord, {layout}:{layout:Pick<Layout,"assigned"|"owner">}) {
  const {assigned} = layout;
  return assigned ? row.transfer_id === assigned.transferId && row.offer_key === assigned.offerKey &&
    row.ownership_tag === null && row.backend === null : row.ownership_tag === layout.owner;
}

export function assertBoundTransfer(row:TorrentRecord|null, id:number, ref:TorrentRef,
  location:DownloadLocation, layout:Pick<Layout,"assigned"|"owner">) {
  const saved = row && torrentLocation(JSON.parse(row.location_json));
  if (!row || row.id !== id || row.client_id !== ref.clientId || row.native_id !== ref.nativeId ||
      !ownedBy(row,{layout}) || !saved || saved.rootId !== location.rootId || saved.relativePath !== location.relativePath)
    throw Error("Transfer no longer matches its saved binding");
  return saved;
}

export type PinnedDownload = Pick<Admission,"layout"> & {
  client: Pick<TorrentClient,"id"|"inspect">;
  records:Pick<Records,"torrent">;
  selection?:SelectionPin;
  location:DownloadLocation;
  metadata:{infoHash:string;files?:TorrentManifest};
  canonical?:boolean;
};

/** Called under the registration lock. A changed binding is not evidence of absence. */
export async function inspectPinnedDownload(
  {layout,client,records,selection,location,metadata,canonical}: PinnedDownload,
  assertActive:()=>void, proof: {sealedAllowed?:boolean; relinquished?():boolean} = {},
) {
  const sourceRoot = downloadDirectory(layout,location);
  const {infoHash} = metadata;
  const descriptor = metadata.files ? {infoHash,files:metadata.files} : selection?.metadata();
  const files:TorrentManifest|undefined = descriptor?.files;
  const ref = {clientId:client.id,nativeId:infoHash};
  const seen = await observePinnedTransfer(client,ref,location,assertActive,files);
  // A preallocated identity can precede creation of both directory and descriptor.
  if (seen !== "absent" || !selection) {
    if (await fs.realpath(sourceRoot) !== sourceRoot) throw Error("Interrupted registration directory changed");
  }
  if (seen !== "absent") {
    if (!descriptor || !files || descriptor.infoHash !== infoHash) throw Error("Missing registration metadata");
    if (seen.integrityError) throw Error("Unverified registration files");
    assertReadable(seen);
    // Settling an unwanted writer only records custody. It cannot repair
    // a missing view or confer permission to publish the remaining files.
    const settlementOnly = !layout.assigned && !seen.seedOnly && proof.relinquished?.();
    const plan = settlementOnly ? null : await inspectCanonicalDownload({
      contentRoot:layout.contentRoot,sourceRoot,clientId:client.id,metadata:descriptor,assertActive,
    });
    if (!settlementOnly && (layout.assigned || canonical) && !plan) throw Error("Unverified transfer ownership");
    if ((layout.assigned || seen.sizeBytes !== null) && seen.sizeBytes !== files.reduce((n,file)=>n+file.size,0))
      throw Error("Unverified registration files");
    const reportsMode = layout.assigned || seen.seedOnly !== undefined || seen.registrationDigest;
    if (seen.seedOnly && (!plan?.sealed || !downloadComplete(seen) || !(layout.assigned || proof.sealedAllowed)))
      throw Error("Transfer mode changed: cannot join a seed without a complete sealed download");
    if (plan?.sealed && !seen.seedOnly && reportsMode) throw Error("Transfer mode changed");
  }
  assertActive();
  const existing = records.torrent(client.id,infoHash);
  if (seen !== "absent" && selection && !existing && !selection.admitted()) throw Error("Missing original download admission");
  if (existing && !ownedBy(existing,{layout})) throw Error("Unverified transfer ownership");
  if (existing && (downloadDirectory(layout,torrentLocation(JSON.parse(existing.location_json))) !== sourceRoot ||
      (layout.assigned && existing.location_json !== JSON.stringify(location))))
    throw Error("Interrupted registration moved");
  return seen === "absent" ? null : {...seen,ref};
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

type RegistrationCommit = Omit<Parameters<typeof ensureRegistration>[0],"add"> & {
  operationId:string;
  pin?():void;
  requirePriorHold?:boolean;
  client:Client;
  mode:"download"|"seed-only";
  location:DownloadLocation;
  metainfo():Uint8Array;
  verify?(ref:TorrentRef):Promise<void>;
  bind(ref:TorrentRef):void;
};

export function commitRegistration(store:AdmissionStore, input:RegistrationCommit) {
  return commit(store,input,false);
}

async function commit(store:AdmissionStore, input:RegistrationCommit, approvedDownload:boolean) {
  const key = {clientId:input.identity.clientId,infoHash:input.identity.nativeId};
  if (input.client.id !== key.clientId) throw Error("Registration client changed");
  let token: string | undefined;
  const {identity,prior,assertActive} = input;
  const {ref} = await ensureRegistration({identity,prior,assertActive,async add() {
    const metainfo = input.metainfo();
    if (inspectMetainfo(metainfo).infoHash !== key.infoHash)
      throw new Error("Torrent metadata changed identity before registration");
    const location = {...input.location};
    token = holdRegistration(store,key,input.operationId,input.pin);
    // Never let a client-owned record mutate the location we verify against.
    const request = {location:{...location},metainfo,...(input.mode==="seed-only" && {seedOnly:true})};
    if (approvedDownload) {
      const approval = {operationId:input.operationId,token,ref:{clientId:key.clientId,nativeId:key.infoHash},location};
      dispatches.set(request,{client:input.client,approval});
    }
    try { return await input.client.ensureAdded(request); }
    finally {
      dispatches.delete(request);
      input.assertActive();
    }
  }});
  if (input.verify) await input.verify(ref);
  settleRegistration(store,key,ref,{
    operationId:input.operationId,token,requirePriorHold:input.requirePriorHold,
    bind(seen) { input.assertActive(); return input.bind(seen); },
  });
  return ref;
}

type Registered = { ref: TorrentRef; location: DownloadLocation; existingId: number | null; reconciliation?: "bound" };

type Transfer<R = void> = Download<R> | DeferredDownload<R> | Join<R>;
export type DownloadStep<R> = {history:R & {jobId:null; idempotent:true}} | Transfer<R> & {
  reject(reason:"blocked"|"capacity"|"reuse", proof?:"bound"|"absent", detail?:string):R;
};

export type DownloadGroup<P,R> = PartGroup<P,R> & {
  prepare(part:P,index:number,assertCurrent:()=>void):DownloadStep<R> | Promise<DownloadStep<R>>;
};

export type Registration<P,T,D> = DownloadGroup<P,T> & {
  complete(dispatch:{results:T[];assertAssigned():void}):D | RejectedRelease | "done";
  cleanup?():void;
};

export function submitDownloads<P,R>(store:AdmissionStore, group:DownloadGroup<P,R>) {
  return submitParts<P,R>({
    ...group,
    async submit(part,index,assertCurrent) {
      const step = await group.prepare(part,index,assertCurrent);
      if ("history" in step) return step.history;
      let pick: {result:R} | undefined;
      // Keep the slot guard live through lock acquisition, inspection and
      // the binding transaction. Only binding may advance this reservation.
      const receipt = await registerLibraryDownload(store,{
        ...step,
        assertActive() { step.assertActive(); assertCurrent(); },
        recordPick(...args) {
          assertCurrent();
          pick = {result:step.recordPick(...args)};
        },
      });
      if ("blocked" in receipt) return step.reject("blocked",receipt.reconciliation);
      if ("noSpace" in receipt) return step.reject("capacity",receipt.reconciliation,receipt.noSpace);
      if ("skipped" in receipt) return step.reject("reuse",receipt.reconciliation);
      if (!pick) throw Error("Missing transfer assignment");
      return pick.result;
    },
  });
}

/** Serialize the ownership check, layout, daemon add and binding, never the transfer itself. */
export function registerLibraryDownload(
  store: AdmissionStore,
  input: Transfer,
): Promise<Registered | { noSpace: string; reconciliation?: "absent" }
  | { skipped: true; reconciliation?: "bound" | "absent" } | BlockedRegistration> {
  const { client, intent, layout, assertActive } = input;
  const { infoHash } = input.metadata;
  const {selection,requireReuse,pinned,reservation,records} = input;
  const identity = {clientId:client.id,infoHash};
  const ref = {clientId:client.id,nativeId:infoHash};
  return withRegistrationLock(identity,async () => {
    assertActive();
    store.registrations.assertWritable(identity);
    const blocked = input.blocked();
    if (blocked && !pinned) return {blocked:true};
    if (!blocked) await input.checkStorage?.();
    assertActive();
    const existing = records.torrent(client.id,infoHash);
    if (existing && (existing.client_id !== client.id || existing.native_id !== infoHash || !ownedBy(existing,input))) {
      if (requireReuse && !pinned) return {skipped:true};
      throw Error("Torrent ownership conflicts with another domain");
    }
    const location = existing ? torrentLocation(JSON.parse(existing.location_json)) : intent.location;
    if ("join" in input && (existing?.id !== input.join.downloadId || input.join.ref.clientId !== client.id ||
        input.join.ref.nativeId !== infoHash)) throw Error("Shared transfer changed while attaching");
    const expected = reservation || "join" in input ? intent.location : pinned;
    if (expected && (location.rootId !== expected.rootId || location.relativePath !== expected.relativePath))
      throw Error("Registration moved before reconciliation");
    const operationId = selection?.operationId ?? (reservation ? reservedAddId(identity,reservation.admission)
      : downloadAddId(identity,layout.owner,input.acquisitionId,location.relativePath));
    let token = store.registrations.assertWritable(identity).users.find(user => user.operationId === operationId)?.token;
    const custody = registrationCustody({recorded:!!existing,held:!!token,
      pin:selection ? "selection" : pinned ? "dispatch" : undefined,reservation:reservation?.evidence()});
    const completed = "join" in input ? input.join.completed : undefined;
    let snapshot:TorrentSnapshot | undefined;
    // A client upgrade cannot retroactively convert an existing plain layout.
    const canonical = !!intent.canonicalDownload && (!existing || !!reservation || !!layout.assigned);
    const unchanged = () => {
      assertActive();
      const fresh = records.torrent(client.id,infoHash);
      if (fresh?.id !== existing?.id || fresh?.transfer_id !== existing?.transfer_id ||
          fresh?.client_id !== existing?.client_id || fresh?.native_id !== existing?.native_id ||
          fresh?.location_json !== existing?.location_json ||
          fresh && !ownedBy(fresh,input)) throw Error("Transfer changed during inspection");
      store.registrations.assertWritable(identity,token);
    };
    const pin = () => { unchanged(); input.beforeAdd?.(location); };
    const bind = (seen:TorrentRef) => {
      unchanged();
      if (custody.shared && requireReuse && !pinned) return;
      if ("join" in input && input.blocked()) throw Error("Shared transfer no longer eligible");
      const id = records.bindDownload(input.acquisitionId,seen,location,input.offerKey);
      if (existing && id !== existing.id) throw Error("Shared transfer changed while attaching");
      assertBoundTransfer(records.torrent(client.id,infoHash),id,ref,location,layout);
      if (completed) {
        if (!snapshot) throw Error("Missing verified registration");
        completed.record(snapshot);
      }
      input.recordPick(seen,location,id,false);
    };
    // Protect a previously empty reservation through inspection. The same
    // admission survives an uncertain dispatch and is consumed only by settlement.
    if (custody.protectBeforeRead) {
      await reservation!.validateTree();
      token = holdRegistration(store,identity,operationId,pin);
    }
    const reuseLost = () => !!requireReuse && (!requireReuse.eligible() || !!existing && !requireReuse.mayRejoin(existing.id));
    let rejectedReuse = false;
    const pinFacts = {layout,client,records,selection,location,canonical,metadata:input.metadata};
    if (custody.inspect) {
      snapshot = await inspectPinnedDownload(pinFacts,assertActive,{
        sealedAllowed:custody.shared,relinquished:() => blocked || (rejectedReuse = reuseLost()),
      }) ?? undefined;
    }
    const prior = custody.inspect ? snapshot?.ref ?? null : "fresh";
    if (completed && "join" in input) {
      if (!snapshot || !completed.accepts(snapshot) || !await completed.verifyFiles()) {
        unchanged();
        return {skipped:true};
      }
      // The client may replace a registration while we inspect its members.
      const current = await observePinnedTransfer(client,ref,location,assertActive,input.metadata.files);
      unchanged();
      if (current === "absent") return {skipped:true};
      assertReadable(current);
      if (snapshot.registrationDigest !== current.registrationDigest || snapshot.seedOnly !== current.seedOnly ||
          !completed.accepts(current) || current.sizeBytes !== snapshot.sizeBytes || current.bytesDone !== snapshot.bytesDone)
        throw Error("Registration changed during member verification");
      snapshot = current;
    }
    if (custody.mustExist && !prior) throw new TorrentNotFoundError();
    const requirePriorHold = custody.requireHold;
    function reconciliation() {
      assertActive();
      if (prior === "fresh" || !(pinned || token)) return;
      unchanged();
      return settleRegistration(store,identity,prior,{operationId,token,requirePriorHold,bind});
    }
    const refused = () => {
      assertActive();
      if (blocked || input.blocked()) return {blocked:true,reconciliation:reconciliation()} as const;
      if (rejectedReuse || reuseLost())
        return {skipped:true,reconciliation:reconciliation()} as const;
    };
    const rejection = refused();
    if (rejection) return rejection;
    const dispatch = !prior || prior === "fresh";
    let metainfo:Uint8Array | undefined;
    if (dispatch) {
      if ("join" in input) throw new TorrentNotFoundError();
      const source = "metainfo" in input ? {bytes:input.metainfo,metadata:input.metadata} : await input.descriptor();
      if (source.metadata.infoHash !== infoHash) throw Error("Registration metadata changed");
      metainfo = source.bytes;
      const {files} = source.metadata;
      const sourceRoot = downloadDirectory(layout,location);
      const capacity = await prepareDownloadDirectory(layout,location,{create:custody.createDirectory,canonical,files});
      let prefill: ReadonlyMap<string, ReuseSourceFile> | undefined;
      if (requireReuse) {
        if (canonical && client.capabilities.pausedAdd && client.capabilities.recheck)
          prefill = await requireReuse.plan() ?? undefined;
        if (!prefill?.size) return {skipped:true,reconciliation:reconciliation()};
      }
      const noSpace = await capacity();
      if (noSpace) {
        reconciliation();
        return {noSpace,...(pinned && {reconciliation:"absent" as const})};
      }
      const stop = refused();
      if (stop) return stop;
      const plan = await prepareCanonicalDownload({contentRoot:layout.contentRoot,sourceRoot,clientId:client.id,metainfo,
        allowCreate:canonical,prefill,assertActive:requireReuse?.assertActive ?? assertActive});
      if (canonical && (!plan?.ready || plan.clientId !== client.id || plan.infoHash !== infoHash))
        throw Error("Missing canonical download reservation");
      if (plan?.sealed) throw Error("Transfer mode changed");
    }
    await reservation?.validateTree();
    reservation?.assertWritable();
    const stop = refused();
    if (stop) return stop;
    unchanged();
    const registered = await commit(store,{
      identity:ref,assertActive,prior,operationId,pin:custody.pinOnDispatch ? pin : undefined,requirePriorHold,
      client,mode:"download",location,metainfo() {
        if ("currentMetainfo" in input) return input.currentMetainfo();
        if (!metainfo) throw Error("Missing download descriptor");
        return metainfo;
      },
      verify:existing && dispatch ? async () => {
        if (!await inspectPinnedDownload(pinFacts,assertActive)) throw new TorrentNotFoundError();
      } : undefined,
      bind(seen) {
        if (!dispatch && custody.pinOnAdoption) pin();
        if (existing && custody.shared && requireReuse && !pinned) {
          unchanged();
          if (reuseLost()) throw Error("Shared transfer no longer eligible");
          input.recordPick(seen,location,existing.id,true);
        } else bind(seen);
      },
    },true);
    return {ref:registered,location,existingId:existing?.id ?? null,...(pinned && {reconciliation:"bound" as const})};
  });
}
