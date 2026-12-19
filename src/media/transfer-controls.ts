import path from "node:path";
import { completeTransmissionSeed } from "./transmission-client";
import { daemonRemovalProof, RemovalNotSent, validateDaemonBinding, type DaemonBinding, type RetirementDaemon, type RetirementDaemonSnapshot } from "./torrent-retirement-transmission";
import { executeRetirement, type RetirementEvidence, type RetirementReceipt } from "@podible/engine/retirement";
import { retirementDigest } from "./torrent-retirement-evidence";
import { assertDownloadIdentity, matchesTorrent } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "./torrent-records-schema";
import type { CrossSeedRepo, OptimisticRegistration } from "./cross-seed-state";
import { TorrentNotFoundError, type DownloadLocation, type SeedClient, type TorrentClient, type TorrentReader, type TorrentRef, type TorrentSnapshot } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import type { RetirementStore } from "@podible/lifecycle/retirement";
import type { FileRecord, ItemServices, Transfer } from "./item-family";

export function downloadLocation(ref:TorrentRef) {
  return {rootId:"items",relativePath:"transfer-"+ref.nativeId};
}

export function observedRegistration(row:TorrentSnapshot, expected:TorrentRef, location = downloadLocation(expected)) {
  if (row.ref.clientId !== expected.clientId || row.ref.nativeId !== expected.nativeId)
    throw Error("Unverified transfer ownership");
  assertDownloadIdentity(row,expected,location);
  if (row.integrityError) throw Error("Unverified registration files");
}

export function sameFiles(files: FileRecord[], expected: FileRecord[]) {
  const originals = new Map(expected.map(file => [file.id,file]));
  return files.length > 0 && expected.length === originals.size && files.length === originals.size && new Set(files.map(f => f.id)).size === files.length &&
    files.every(f => originals.get(f.id)?.path === f.path && originals.get(f.id)?.sizeBytes === f.sizeBytes);
}

export type Qualification<T extends RetirementReceipt> =
  | Extract<RetirementEvidence<T>,{kind:"blocked"|"abort"}>
  | (Pick<Extract<RetirementEvidence<T>,{kind:"present"}>,"kind"|"obligation"|"seedFloor"|"plan"|"eligible"|"verify"> & {
      verifyFiles?():Promise<void>;
      validateCandidate?(intent:T,fresh:RetirementDaemonSnapshot):Promise<void>;
    });

// Inventory owners supply the claim and its extra proof. Only this path
// binds a daemon observation to a send and a subsequent absence check.
export function retireDaemonRecord<T extends RetirementReceipt & {daemonIdentityDigest:string}, B extends DaemonBinding>(
  daemon:RetirementDaemon<B>, binding:B,
  input:Omit<Parameters<typeof executeRetirement<T>>[0],"observe"> & {
    now?:()=>number;
    includeFiles:boolean;
    beforeRead?():Promise<string|undefined>;
    qualify(snapshot:RetirementDaemonSnapshot):Promise<Qualification<T>>;
    checkSession?(intent:T,after:RetirementDaemonSnapshot):void;
  },
) {
  const {prior,active,advance,checkpoint} = input;
  function assertIdentity(snapshot:RetirementDaemonSnapshot, intent:T|null) {
    if (snapshot.clientId !== binding.clientId) throw Error("Registration client changed");
    if (intent && intent.daemonIdentityDigest !== snapshot.identityDigest)
      throw Error("Private daemon identity/session/record changed; removal is not replayed");
  }
  return executeRetirement<T>({prior,active,advance,checkpoint,
    async observe() {
      if (daemon.clientId !== binding.clientId) throw Error("Registration client changed");
      if (input.beforeRead) {
        const reason = await input.beforeRead();
        active();
        if (reason) return {kind:"abort",reason};
      }
      const snapshot = await daemon.read(binding,input.includeFiles);
      active();
      assertIdentity(snapshot,prior);
      if (snapshot.record === null && prior && prior.phase !== "planned") return {kind:"absent"};
      const review = await input.qualify(snapshot);
      if (review.kind !== "present") return review;
      const {validateCandidate,verifyFiles,...claim} = review;
      const observed = daemonRemovalProof(binding,snapshot,(input.now ?? Date.now)());
      if (observed && verifyFiles) await verifyFiles();
      return {
        ...claim,observed,
        notSent:error => error instanceof RemovalNotSent,
        remove:(intent,authorize) => daemon.removeRecord(binding,snapshot,claim.obligation,proof => {
          if (!authorize(proof)) throw Error("Final registration evidence changed");
        },validateCandidate && (fresh => validateCandidate(intent,fresh))),
        async confirmAbsent(intent) {
          const after = await daemon.read(binding);
          active();
          assertIdentity(after,intent);
          input.checkSession?.(intent,after);
          return after.record === null;
        },
      };
    },
  });
}

export function itemRetirementReview(services: ItemServices, input: {
  transfer: Transfer; operationId: string; store: RetirementStore; workId:string; files(): FileRecord[];
  directory():string;
  verify(members:{index:number;path:string;size:number}[],files:FileRecord[]):Promise<void>;
  assertActive(): void;
}) {
  const {transfer,operationId,store,assertActive} = input;
  const {clientId,nativeId} = transfer;
  return {
    clientId,nativeId,busy:() => store.busy(transfer),
    run:() => withRegistrationLock({clientId,infoHash:nativeId}, async () => {
      assertActive();
      if (clientId !== services.client.id) throw Error("Registration client changed");
      const removal = store.removal(input.workId,transfer,operationId);
      const directory = input.directory(), owner = services.ownershipTag;
      const binding = {clientId,hash:nativeId,directory,owner,bindingDigest:retirementDigest([transfer.id,directory,owner])};
      return retireDaemonRecord(services.retirement,binding,{
        prior:removal.prior, advance:removal.advance, active:assertActive, includeFiles:true,
        async qualify(current) {
          if (!current.record) return {kind:"blocked",blocker:"missing-dispatch"};
          const row = validateDaemonBinding(binding,current);
          if (!row.labels.includes("Podible Seed Only") || !row.files?.length ||
              row.fileStats?.length !== row.files.length || row.fileStats.some(file => file.wanted))
            throw Error("Transfer mode changed");
          if (!completeTransmissionSeed(row) || row.files.some(file => file.bytesCompleted !== file.length) ||
              row.files.reduce((sum,file)=>sum+file.length,0) !== row.totalSize)
            return {kind:"blocked",blocker:"incomplete-transfer"};
          const files = input.files();
          const members = row.files.map(({name,length},index) => {
            if (path.isAbsolute(name) || /[\\\x00-\x1f]/.test(name) || name.split("/").some(part => !part || part==="." || part===".."))
              throw Error("Invalid registration member");
            return {index,path:path.join(directory,name),size:length};
          });
          return {
            kind:"present",obligation:"minimum",seedFloor:() => 0,
            verifyFiles:() => input.verify(members,files),
            plan:proof => removal.plan(proof,current.identityDigest),
            eligible:value => removal.eligible(value) && sameFiles(files,input.files()) && input.directory() === directory,
            async validateCandidate(_,fresh) {
              if (JSON.stringify(fresh.record?.files) !== JSON.stringify(row.files) ||
                  JSON.stringify(fresh.record?.fileStats) !== JSON.stringify(row.fileStats))
                throw Error("Registration members changed");
            },
          };
        },
      });
    }),
  };
}

type Binding = {
  ref: TorrentRef;
  location: DownloadLocation;
  assertActive(): void;
};

function assertIdentity(client: Pick<TorrentClient, "id">, binding: Binding, snapshot: TorrentSnapshot) {
  binding.assertActive();
  if (client.id !== binding.ref.clientId || !matchesTorrent(snapshot, binding.ref, binding.location))
    throw new Error("Torrent control refused a changed identity or layout");
}

type Managed = Binding & {
  records: { torrent(clientId: string, hash: string): Pick<TorrentRecord, "id" | "ownership_tag" | "location_json"> | null };
  downloadId: number;
  owner: string;
};

export type DownloadClaim = Managed & {
  acquisitionId: number;
  records: { canInterruptDownload(id: number, acquisitionId: number): boolean };
};

function exclusive(input: DownloadClaim) {
  const { ref, location, records, downloadId } = input;
  input.assertActive();
  const row = records.torrent(ref.clientId, ref.nativeId);
  if (!row || row.id !== downloadId || row.ownership_tag !== input.owner) return false;
  const current = torrentLocation(JSON.parse(row.location_json));
  if (current.rootId !== location.rootId || current.relativePath !== location.relativePath) return false;
  return input.records.canInterruptDownload(downloadId, input.acquisitionId);
}

type Pause = DownloadClaim & { observed: TorrentSnapshot };

/** A stall is evidence, not continuing permission to pause. */
export function pauseIfUnneeded(client: Pick<TorrentClient, "id" | "inspect" | "quiesce">, input: Pause) {
  const { ref } = input;
  return withRegistrationLock({ clientId: ref.clientId, infoHash: ref.nativeId }, async () => {
    if (client.id !== ref.clientId || !exclusive(input)) return;
    const {observed} = input;
    assertIdentity(client,input,observed);
    const stalled = (row:TorrentSnapshot) => {
      assertIdentity(client,input,row);
      return !observed.seedOnly && !row.seedOnly && !row.complete && row.state === "downloading" &&
        row.errorKind !== "storage" && row.bytesDone !== null && row.bytesDone === observed.bytesDone &&
        row.registrationDigest === observed.registrationDigest && (row.downloadBytesPerSecond ?? 0) <= 0 && exclusive(input);
    };
    if (!stalled(await client.inspect(ref))) return;
    const revoked = new Error("Pause no longer needed");
    try {
      await client.quiesce(ref,current => { if (!stalled(current)) throw revoked; });
    } catch (error) {
      if (error !== revoked) throw error;
    }
  });
}

export async function resumeDownload(client: Pick<TorrentClient, "id" | "inspect" | "resume" | "resumeWhenStable">,
  binding: Binding, observation?: TorrentSnapshot, mode: "start" | "recover" = "recover") {
  binding.assertActive();
  const seen = observation ?? await client.inspect(binding.ref);
  assertIdentity(client, binding, seen);
  if (seen.seedOnly || seen.integrityError || seen.errorKind === "storage" || seen.state === "seeding") return;
  if (mode === "recover") {
    if (seen.complete) return;
    if (seen.state === "checking") return client.resumeWhenStable?.(binding.ref);
    if (seen.state !== "inactive") return;
  }
  if (seen.state !== "checking") return client.resume(binding.ref);
}

/** Rechecking stops the torrent too. Never interrupt another acquisition to do it. */
export function recheckDownload(client: Pick<TorrentClient, "id" | "inspect" | "recheck">, claim: DownloadClaim) {
  const { ref } = claim;
  return withRegistrationLock({ clientId: ref.clientId, infoHash: ref.nativeId }, async () => {
    if (client.id !== ref.clientId || !exclusive(claim)) throw new Error("Recheck requires an exclusively owned download");
    const fresh = await client.inspect(ref);
    assertIdentity(client, claim, fresh);
    if (fresh.seedOnly || !exclusive(claim)) throw new Error("Recheck requires an exclusively owned download");
    if (fresh.state !== "checking") await client.recheck(ref);
  });
}

/** Shared files must never take the writable download path, even during recovery. */
export function seedControls(client: SeedClient, records: CrossSeedRepo, registration: OptimisticRegistration,
  assertActive: () => void, layout: () => Promise<unknown>, blocked: () => boolean,
  item?: {transfer:Transfer; files:FileRecord[]; verify():Promise<void>; checkCurrent?():void}) {
  const { location, operationId, planId, plan } = registration;
  const ref = registration.ref;
  const reader:TorrentReader = client;
  const manifest = item && plan.files.map(file => ({path:file.candidatePath,size:file.size}));
  const locked = (send:()=>Promise<void>) => withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},send);
  let digest = registration.removalDigest;
  function owned() {
    assertActive();
    if (client.id !== ref.clientId || !client.capabilities.optimisticSeeding || !client.capabilities.readOnlySeeding ||
        !records.ownsOptimisticRegistration(operationId))
      throw new Error("Optimistic registration ownership changed");
  }
  function validate(seen: TorrentSnapshot, requireProtection = true) {
    owned();
    if (!matchesTorrent(seen,ref,location)) throw Error("Reuse requires the exact active files and layout");
    if (seen.sizeBytes !== plan.summary.totalBytes || (requireProtection && seen.seedOnly !== true))
      throw new Error("Optimistic daemon layout or protection changed");
    if (digest && seen.registrationDigest !== digest) throw Error("Seed changed before control");
    if (item) {
      item.checkCurrent?.();
      if (!seen.registrationDigest || ref.clientId !== item.transfer.clientId || ref.nativeId !== item.transfer.nativeId ||
          !sameFiles(plan.sources.map(({id,path,size}) => ({id,path,sizeBytes:size})),item.files))
        throw Error("Reuse requires the exact active files");
    }
  }
  function guard(seen:TorrentSnapshot, starting = false) {
    validate(seen,false);
    return (current:TorrentSnapshot) => {
      validate(current,false);
      if (current.registrationDigest !== seen.registrationDigest || current.seedOnly !== seen.seedOnly ||
          current.state !== seen.state || current.integrityError !== seen.integrityError ||
          current.errorKind !== seen.errorKind || current.complete !== seen.complete || (starting && blocked()))
        throw Error("Seed changed before control");
    };
  }
  async function inspect(protectedOnly = true) {
    owned();
    const seen = await reader.inspect(ref,manifest);
    // A disappeared member is not proof that the registration is absent.
    if (item) try { await item.verify(); } catch (error) {
      if (error instanceof TorrentNotFoundError) throw Error("Missing seed members");
      throw error;
    }
    digest ??= seen.registrationDigest;
    validate(seen,protectedOnly);
    return seen;
  }
  async function read() {
    const seen = await inspect();
    if (blocked() || records.isIncompatible(ref.nativeId,planId))
      throw Error("Optimistic registration is no longer eligible");
    return seen;
  }
  async function confirmAbsent() {
    owned();
    await client.forgetSeedOnlyIntent?.(ref, location);
    owned();
    records.completeOptimisticRemoval(operationId);
  }
  async function reconcileMismatch(mismatch?: TorrentSnapshot) {
    const pending = registration.status === "removing" && records.isIncompatible(ref.nativeId, planId);
    const claim = () => {
      owned();
      records.markIncompatible(ref.nativeId, planId, "Client reported a piece mismatch for this source layout",operationId,digest);
    };
    if (pending) claim();
    let seen;
    try {
      seen = await inspect(false);
      if (seen.seedOnly !== true || (!pending && blocked())) {
        if (seen.state !== "inactive") await client.quiesce(ref,guard(seen));
        return;
      }
    }
    catch (error) {
      if (!pending || !(error instanceof TorrentNotFoundError)) throw error;
      return confirmAbsent();
    }
    if (mismatch) validate(mismatch);
    if (!pending) {
      if ((mismatch ?? seen).integrityError !== "piece-mismatch") return;
      claim();
    }
    await client.quiesce(ref,guard(seen));
    await layout();
    const fresh = await inspect();
    await client.removeRecord(ref,guard(fresh));
    try { await inspect(); }
    catch (error) {
      if (!(error instanceof TorrentNotFoundError)) throw error;
      return confirmAbsent();
    }
    throw new Error("Optimistic record removal is not yet confirmed");
  }
  return {
    reconcileMismatch,
    read,
    pause: (seen:TorrentSnapshot) => locked(() => client.quiesce(ref,guard(seen))),
    protect: () => locked(async () => {
      const seen = await inspect(false);
      await client.quiesce(ref,guard(seen));
    }),
    start: () => locked(async () => {
      await layout();
      const seen = await read();
      if (!client.resumeSeedOnly) throw Error("Client lost seed-only support");
      if (seen.state === "inactive" && seen.complete && !seen.integrityError &&
          seen.errorKind !== "storage" && seen.errorKind !== "unknown") await client.resumeSeedOnly(ref,guard(seen,true));
    }),
    mismatch: (seen:TorrentSnapshot) => locked(() => reconcileMismatch(seen)),
  };
}
