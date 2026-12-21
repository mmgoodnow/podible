import { realpath } from "node:fs/promises";
import { recoverMissingTorrentSource, type RecoveryWait } from "./recovery-source";
import { inspectIfPresent, type DownloadLocation, type TorrentClient, type TorrentRef, type TorrentSnapshot } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import { type DownloadClaim, downloadLocation, pauseIfUnneeded, recheckDownload, resumeDownload } from "./transfer-controls";
import { downloadDirectory } from "./transfer-manager";
import { inspectCanonicalDownload, readCanonicalDownload, sealCanonicalDownload } from "./canonical-download";
import { assertDownloadIdentity, downloadComplete, matchesTorrent } from "./download-lifecycle";
import { RejectedRelease } from "@podible/engine/acquisition";
import { advanceDownloadProgress, type ObservationWait, observeTransfers, retainsPrefill, verifyPrefill } from "@podible/engine/observation";

export type SealedSource = {
  contentRoot:string; sourceRoot:string; row:TorrentSnapshot;
  reservation:Awaited<ReturnType<typeof sealObservedDownload>>;
};
type ObservationClient = Pick<TorrentClient, "id" | "inspect" | "inspectGroup" | "resume" |
  "resumeWhenStable" | "sealDownload">;
type ControlClient = Pick<TorrentClient,"id" | "inspect" | "quiesce" | "recheck">;
type Storage = Pick<SealedSource,"contentRoot"|"sourceRoot"> & {
  client:ObservationClient;
  metadata?:Parameters<typeof inspectCanonicalDownload>[0]["metadata"];
};

type Member = {
  client:Pick<TorrentClient,"id"|"inspect"|"inspectGroup"|"resume"|"resumeWhenStable">;
  ref:TorrentRef;
  location:DownloadLocation;
  assertActive():void;
  record?(row:TorrentSnapshot):void;
  passive?:boolean;
  metadata?():Promise<NonNullable<Storage["metadata"]>>;
  verifyDirectory?():Promise<void>;
  storage?():Promise<Storage>;
  control?:{client:ControlClient;claim:DownloadClaim;repair?:{
    sourceRoot:string; metadata:Parameters<typeof recoverMissingTorrentSource>[0]["metadata"]; subscribe():RecoveryWait;
  }};
  prefill?:{size:number;verified:number;eligible():boolean};
};

// Only private, partially reused downloads may ask for a piece check. This
// is not a registration check for ordinary downloads or seed-only offers.
export async function prepareLocalReuse(input:{
  client:Pick<ControlClient,"id" | "inspect" | "recheck">; claim:DownloadClaim; contentRoot:string; sourceRoot:string;
  size:number; minimum:number; priorBytes?:number; deadline?:number;
  eligible():boolean; allowed():boolean; wait:ObservationWait;
  save(state:{prefillDeadline:number}|{localBytes:number}):void;
}) {
  const {client,claim,wait,eligible,priorBytes,size,minimum,deadline,allowed} = input;
  const {ref,location} = claim;
  const plan = await readCanonicalDownload(input.contentRoot,input.sourceRoot);
  claim.assertActive();
  if (!plan?.ready || plan.clientId !== ref.clientId || plan.infoHash !== ref.nativeId || !eligible()) return null;
  wait.subscribe();
  const verified = await verifyPrefill({
    size,minimum,priorBytes,deadline,allowed,
    async observe() {
      const row = await client.inspect(ref);
      claim.assertActive();
      assertDownloadIdentity(row,ref,location);
      return row;
    },
    pin(prefillDeadline) {
      input.save({prefillDeadline});
      wait.subscribe();
    },
    async verifyLocalPieces() {
      if (eligible()) await recheckDownload(client,claim);
    },
    park(seen,delay) {
      return wait.park([{progress:advanceDownloadProgress(seen),offline:false}],delay);
    },
  });
  if (!eligible()) return null;
  if (verified && priorBytes === undefined) input.save({localBytes:verified});
  return {size,verified,eligible};
}

// Observation does not grant control. Under the same lock used for adds,
// recheck the caller's authority and the client instance before resuming.
export function downloadObservation(members:readonly Member[]) {
  const seen:TorrentSnapshot[] = [];
  async function resume(index = 0) {
    const member = members[index]!;
    if (member.passive) return;
    const {client,ref,prefill} = member;
    return withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async () => {
      member.assertActive();
      const prior = seen[index];
      if (!prior) throw Error("Missing download observation");
      await member.verifyDirectory?.();
      const current = await client.inspect(ref);
      if (prior.registrationDigest !== current.registrationDigest)
        throw Error("Registration changed before resume");
      if (prefill && (!retainsPrefill(current,prefill.size,prefill.verified) || !prefill.eligible()))
        throw Error("Download can no longer resume safely with local reuse");
      await resumeDownload(client,member,current);
    });
  }
  return {
    async read() {
      const client = members[0]!.client;
      if (members.some(m => m.client.id !== m.ref.clientId)) throw Error("Registration client changed");
      if (members.length > 1 && client.inspectGroup && members.every(m => m.client.id === client.id))
        return client.inspectGroup(members.map(m => m.ref));
      return Promise.all(members.map(m => inspectIfPresent(m.client,m.ref)));
    },
    record(row:TorrentSnapshot,index:number) {
      seen[index] = row;
      members[index]!.record?.(row);
    },
    resume,
    resumeWhenStable:members.some(m => !m.passive && !m.prefill && m.client.resumeWhenStable) ? resume : undefined,
  };
}

type Batch<S> = {ready:readonly S[]; park?:()=>never};
export type WatchedMember = Member & {key:string};

export function registeredMember<T extends Pick<Member,"ref"|"assertActive"|"metadata"|"record"|"control"|"prefill"|"passive"> & {
  client:ObservationClient; location?:DownloadLocation;
  storage:{downloadRoot:string; contentRoot:string};
  directory?():Promise<string>;
}>(input:T) {
  const {client,ref,storage,directory,...member} = input;
  const location = input.location ?? downloadLocation(ref);
  const sourceRoot = downloadDirectory({...storage,rootId:location.rootId},location);
  const verifyDirectory = async () => {
    if ((directory ? await directory() : await realpath(sourceRoot)) !== sourceRoot)
      throw Error("Transfer directory changed");
    member.assertActive();
  };
  return {
    ...member,client,ref,location,verifyDirectory,
    async storage() {
      await verifyDirectory();
      return {client,sourceRoot,contentRoot:storage.contentRoot,metadata:await member.metadata?.()};
    },
  };
}

export function sealedSources(rows:readonly TorrentSnapshot[], receipts:readonly (SealedSource|undefined)[], count:number) {
  if (rows.length !== count || receipts.length !== count) throw Error("Incomplete sealed group");
  return rows.map((row,index) => {
    const source = receipts[index];
    if (!source?.reservation?.sealed || source.row !== row) throw Error("Missing sealed registration");
    return source;
  });
}
export type Watch<P extends WatchedMember,S> = Omit<Parameters<typeof observeTransfers<P,TorrentSnapshot,RejectedRelease>>[0],
  "read"|"record"|"resume"|"resumeWhenStable"|"validate"|"seal"|"pause"|"partial"> & {
  validate?(part:P,row:TorrentSnapshot):void;
  settled?(failure?:RejectedRelease):void;
  partial?(complete:readonly P[], receipts:readonly (SealedSource|undefined)[]):readonly S[];
  completed(rows:TorrentSnapshot[], receipts:readonly (SealedSource|undefined)[]):readonly S[]|Promise<readonly S[]>;
};

export async function watchDownloads<P extends WatchedMember,S>(input:Watch<P,S>):Promise<Batch<S>|RejectedRelease> {
  for (const part of input.parts) {
    if (part.passive || !part.control) continue;
    const {client,claim,repair} = part.control;
    if (client.id !== part.client.id || claim.ref.clientId !== part.ref.clientId ||
        claim.ref.nativeId !== part.ref.nativeId || claim.location.rootId !== part.location.rootId ||
        claim.location.relativePath !== part.location.relativePath) throw Error("Transfer control does not match observation");
    if (repair) {
      part.assertActive();
      await recoverMissingTorrentSource({client,claim,sourceRoot:repair.sourceRoot,metadata:repair.metadata,watch:repair.subscribe()});
    }
  }
  const watch = downloadObservation(input.parts);
  const shared = input.parts.filter(part => part.passive && part.storage);
  const sealed = new Map<P,SealedSource>();
  const receipt = (part:P) => sealed.get(part);
  const next = await observeTransfers<P,TorrentSnapshot,RejectedRelease|Batch<S>>({
    ...input,...watch,
    record(row,index) {
      input.parts[index]!.assertActive();
      watch.record(row,index);
    },
    readyForInspection:shared.length ? async () => {
      for (const part of shared) {
        const {contentRoot,sourceRoot} = await part.storage!();
        const plan = await readCanonicalDownload(contentRoot,sourceRoot);
        part.assertActive();
        if (!plan) continue;
        if (!plan.ready || plan.clientId !== part.ref.clientId || plan.infoHash !== part.ref.nativeId)
          throw Error("Shared download reservation changed");
        if (!plan.sealed) return false;
      }
      return input.readyForInspection ? input.readyForInspection() : true;
    } : input.readyForInspection,
    resume:input.parts.every(m => m.passive) ? undefined : watch.resume,
    validate(part,row) {
      assertDownloadIdentity(row,part.ref,part.location);
      if (part.metadata && row.integrityError) throw Error("Unverified registration files");
      if (part.metadata && !row.registrationDigest && !row.complete) throw Error("Missing registration identity");
      if (part.metadata && row.seedOnly && !downloadComplete(row)) throw Error("Transfer mode changed");
      input.validate?.(part,row);
    },
    partial:input.partial && ((parts,park) => {
      const ready = input.partial!(parts,parts.map(receipt));
      if (ready.length) return {ready,park};
    }),
    async seal(part,row) {
      if (part.passive || !part.storage) return;
      part.assertActive();
      const {contentRoot,sourceRoot,client,metadata} = await part.storage();
      part.assertActive();
      if (client.id !== part.client.id) throw Error("Storage client changed");
      if (part.metadata && (!row.registrationDigest || !metadata || !downloadComplete(row) ||
          row.sizeBytes !== metadata.files.reduce((sum,file) => sum + file.size,0)))
        throw Error("Unverified completed registration");
      const reservation = await sealObservedDownload(contentRoot,sourceRoot,client,row,part.assertActive,metadata);
      part.assertActive();
      sealed.set(part,{contentRoot,sourceRoot,row,reservation});
    },
    pause(part,observed) {
      if (!part.passive && !observed.seedOnly && part.control)
        return pauseIfUnneeded(part.control.client,{...part.control.claim,observed});
    },
  });
  if (next instanceof RejectedRelease || "ready" in next) return next;
  if (next.kind !== "complete") {
    const failure = new RejectedRelease(next.kind,next.part.key,next.part.ref.nativeId);
    input.settled?.(failure);
    return failure;
  }
  input.settled?.();
  const ready = await input.completed(next.rows,input.parts.map(receipt));
  input.assertActive();
  return {ready};
}

// A receipt can cross a sibling's import, but not a client or layout change.
export function verifyCompletion(row:TorrentSnapshot, prior:TorrentSnapshot, protectedOnly:boolean, message:string) {
  if (!matchesTorrent(row,prior.ref,prior.location) || !downloadComplete(row) || !downloadComplete(prior) ||
      row.registrationDigest !== prior.registrationDigest || row.sizeBytes !== prior.sizeBytes ||
      (protectedOnly && !row.seedOnly)) throw Error(message);
}

// The same info hash can be removed and re-added while a worker is waiting.
// Bind the stop, file selection and restart to the registration we observed.
export function sealObservedDownload(contentRoot:string, sourceRoot:string, client:ObservationClient,
  seen:TorrentSnapshot, active:()=>void = () => {}, metadata?:Parameters<typeof inspectCanonicalDownload>[0]["metadata"]) {
  const {ref,registrationDigest} = seen;
  const changed = "Canonical registration changed during sealing";
  return withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async () => {
    active();
    const plan = metadata
      ? await inspectCanonicalDownload({contentRoot,sourceRoot,clientId:client.id,metadata,assertActive:active})
      : await readCanonicalDownload(contentRoot,sourceRoot);
    guard(seen);
    if (!plan) {
      if (metadata) throw Error("Missing canonical reservation");
      return null;
    }
    if (!plan.ready || plan.clientId !== client.id || client.id !== ref.clientId || plan.infoHash !== ref.nativeId ||
        (seen.sizeBytes !== null && seen.sizeBytes !== plan.files.reduce((n,file)=>n+file.size,0)))
      throw Error(changed);
    function guard(row:TorrentSnapshot, protectedOnly=false) {
      active();
      verifyCompletion(row,seen,protectedOnly,changed);
    }
    async function verify(protectedOnly:boolean) {
      guard(await client.inspect(ref,metadata?.files),protectedOnly);
    }
    if (registrationDigest) await verify(plan.sealed || !!seen.seedOnly);
    if (!plan.sealed) {
      await sealCanonicalDownload(contentRoot,sourceRoot,client,ref,active,{
        guard,
        async confirm() { if (registrationDigest) await verify(true); },
      });
    }
    const sealed = await readCanonicalDownload(contentRoot,sourceRoot);
    active();
    if (!sealed?.sealed || JSON.stringify(sealed) !== JSON.stringify({...plan,sealed:true}))
      throw Error("Invalid sealed download reservation");
    return sealed;
  });
}
