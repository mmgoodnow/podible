import { inspectIfPresent, type DownloadLocation, type TorrentClient, type TorrentRef, type TorrentSnapshot } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import { type DownloadClaim, pauseIfUnneeded, resumeDownload } from "./transfer-controls";
import { inspectCanonicalDownload, readCanonicalDownload, sealCanonicalDownload } from "./canonical-download";
import { assertDownloadIdentity, downloadComplete } from "./download-lifecycle";
import { RejectedRelease } from "@podible/engine/acquisition";
import { observeTransfers, retainsPrefill } from "@podible/engine/observation";

export type SealedSource = {
  contentRoot:string; sourceRoot:string; row:TorrentSnapshot;
  reservation:Awaited<ReturnType<typeof sealObservedDownload>>;
};
type Storage = Pick<SealedSource,"contentRoot"|"sourceRoot"> & {
  client:TorrentClient;
  metadata?:Parameters<typeof inspectCanonicalDownload>[0]["metadata"];
};

type Member = {
  client:Pick<TorrentClient,"id"|"inspect"|"inspectGroup"|"resume"|"resumeWhenStable">;
  ref:TorrentRef;
  location:DownloadLocation;
  assertActive():void;
  record?(row:TorrentSnapshot):void;
  passive?:boolean;
  storage?():Promise<Storage>;
  control?:{client:TorrentClient;claim:DownloadClaim};
  prefill?:{size:number;verified:number;eligible():boolean};
};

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
export type Watch<P extends WatchedMember,S> = Omit<Parameters<typeof observeTransfers<P,TorrentSnapshot,RejectedRelease>>[0],
  "read"|"record"|"resume"|"resumeWhenStable"|"validate"|"seal"|"pause"|"partial"> & {
  validate?(part:P,row:TorrentSnapshot):void;
  settled?(failure?:RejectedRelease):void;
  partial?(complete:readonly P[], receipts:readonly (SealedSource|undefined)[]):readonly S[];
  completed(rows:TorrentSnapshot[], receipts:readonly (SealedSource|undefined)[]):readonly S[]|Promise<readonly S[]>;
};

export async function watchDownloads<P extends WatchedMember,S>(input:Watch<P,S>):Promise<Batch<S>|RejectedRelease> {
  const watch = downloadObservation(input.parts);
  const sealed = new Map<P,SealedSource>();
  const receipt = (part:P) => sealed.get(part);
  const next = await observeTransfers<P,TorrentSnapshot,RejectedRelease|Batch<S>>({
    ...input,...watch,
    resume:input.parts.every(m => m.passive) ? undefined : watch.resume,
    validate(part,row) {
      assertDownloadIdentity(row,part.ref,part.location);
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
      const reservation = await sealObservedDownload(contentRoot,sourceRoot,client,row,part.assertActive,metadata);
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

// The same info hash can be removed and re-added while a worker is waiting.
// Bind the stop, file selection and restart to the registration we observed.
export function sealObservedDownload(contentRoot:string, sourceRoot:string, client:TorrentClient,
  seen:TorrentSnapshot, active:()=>void = () => {}, metadata?:Parameters<typeof inspectCanonicalDownload>[0]["metadata"]) {
  const {ref,location,registrationDigest} = seen;
  return withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async () => {
    active();
    const plan = metadata
      ? await inspectCanonicalDownload({contentRoot,sourceRoot,clientId:client.id,metadata,assertActive:active})
      : await readCanonicalDownload(contentRoot,sourceRoot);
    if (!plan) {
      if (metadata) throw Error("Missing canonical reservation");
      return null;
    }
    if (!plan.ready || plan.clientId !== client.id || client.id !== ref.clientId || plan.infoHash !== ref.nativeId)
      throw Error("Canonical registration changed during sealing");
    function guard(row:TorrentSnapshot) {
      active();
      assertDownloadIdentity(row,ref,location);
      if (!downloadComplete(row) || row.registrationDigest !== registrationDigest || row.sizeBytes !== seen.sizeBytes)
        throw Error("Canonical registration changed during sealing");
    }
    async function verify(protectedOnly:boolean) {
      const row = await client.inspect(ref,metadata?.files);
      guard(row);
      if (protectedOnly && !row.seedOnly) throw Error("Canonical registration changed during sealing");
    }
    guard(seen);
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
