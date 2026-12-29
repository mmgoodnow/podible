import { daemonRemovalProof, RemovalNotSent, type DaemonBinding, type RetirementDaemon, type RetirementDaemonSnapshot } from "./torrent-retirement-transmission";
import { executeRetirement, type RetirementEvidence, type RetirementReceipt } from "@podible/engine/retirement";
import { assertDownloadIdentity, matchesTorrent } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "@podible/lifecycle/registration";
import type { CrossSeedRepo, OptimisticRegistration } from "./cross-seed-state";
import { TorrentNotFoundError, type DownloadLocation, type SeedClient, type TorrentClient, type TorrentGuard, type TorrentRef, type TorrentSnapshot } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import type { FileRecord } from "@podible/engine/item";
import type { Transfer } from "@podible/application/item-command";

type RepairCommand = "recheck" | "quiesce" | "protectDownload" | "sealDownload" | "resumeSeedOnly";

// Keep the live client identity check on the command boundary. The
// caller must also prove the exact registration, location and custody.
export async function controlTransfer(client:Partial<Pick<TorrentClient,RepairCommand>>,
  command:RepairCommand,ref:TorrentRef,verify:TorrentGuard) {
  const send=client[command];
  if (!send || !verify) throw Error("Missing guarded transfer control");
  const pin={...ref};
  await send.call(client,{...pin},(current:TorrentSnapshot)=>{
    if (current.ref.clientId!==pin.clientId || current.ref.nativeId!==pin.nativeId)
      throw Error("Changed transfer registration");
    if (command==="resumeSeedOnly" && (!current.seedOnly || !current.complete ||
        current.integrityError || current.errorKind==="storage" || current.errorKind==="unknown"))
      throw Error("Cannot start an unverified seed");
    verify(current);
  });
}

export function downloadLocation(ref:TorrentRef) {
  return {rootId:"items",relativePath:"transfer-"+ref.nativeId};
}

async function guarded<T>(active:()=>void, send:()=>Promise<T>) {
  active();
  try { return await send(); }
  finally { active(); }
}

export function guardedDaemon<B extends DaemonBinding>(daemon:RetirementDaemon<B>, active:()=>void):RetirementDaemon<B> {
  return {
    clientId:daemon.clientId,
    read:(binding,files)=>guarded(active,()=>daemon.read(binding,files)),
    removeRecord:(binding,expected,obligation,authorize,verify)=>guarded(active,()=>
      daemon.removeRecord(binding,expected,obligation,proof=>{ active(); authorize(proof); },verify)),
  };
}

type ControlScope = {
  active():void;
  owned(ref:TorrentRef):DownloadLocation;
};

// The calling policy holds the registration lock across observation and
// control. Recheck ownership at the provider's last read, not just at entry.
function controlScope(client:Pick<TorrentClient,"id">, {active,owned}:ControlScope) {
  const {id} = client;
  return function control<T>({clientId,nativeId}:TorrentRef,
    send:(ref:TorrentRef,location:DownloadLocation,check:(guard?:TorrentGuard)=>TorrentGuard)=>Promise<T>) {
    return guarded(active,()=>{
      const ref = {clientId,nativeId};
      if (id !== clientId || client.id !== id) throw Error("Registration client changed");
      const location = {...owned(ref)};
      function check(guard?:TorrentGuard):TorrentGuard {
        if (!guard) throw Error("Missing transfer control guard");
        return row=>{
          active();
          if (!matchesTorrent(row,ref,location) || !matchesTorrent(row,ref,owned(ref)))
            throw Error("Torrent control refused a changed identity or layout");
          guard(row);
        };
      }
      return send({...ref},location,check);
    });
  };
}

type DownloadControls = Pick<TorrentClient,"resume"|"resumeWhenStable"|"sealDownload">;
export function scopedDownloadControls(client:DownloadControls & {id:string}, scope:ControlScope):DownloadControls {
  const control = controlScope(client,scope);
  return {
    resume:ref=>control(ref,pin=>client.resume(pin)),
    resumeWhenStable:client.resumeWhenStable && (ref=>control(ref,pin=>client.resumeWhenStable!(pin))),
    sealDownload:client.sealDownload && ((ref,guard)=>control(ref,(pin,_,check)=>client.sealDownload!(pin,check(guard)))),
  };
}

type InterruptControls = Pick<TorrentClient,"quiesce"|"recheck">;
export function scopedInterruptControls(client:InterruptControls & {id:string}, scope:ControlScope):InterruptControls {
  const control = controlScope(client,scope);
  return {
    quiesce:(ref,guard)=>control(ref,(pin,_,check)=>client.quiesce(pin,check(guard))),
    recheck:ref=>control(ref,pin=>client.recheck(pin)),
  };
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
  | (Pick<Extract<RetirementEvidence<T>,{kind:"present"}>,"kind"|"obligation"|"seedFloor"|"plan"|"eligible"|"verify"|"verifyFiles"> & {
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
      const {validateCandidate,...claim} = review;
      const observed = daemonRemovalProof(binding,snapshot,(input.now ?? Date.now)());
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

export async function startProtectedSeed(client: Pick<SeedClient, "resumeSeedOnly">, ref: TorrentRef,
  verify: TorrentGuard) {
  if (!client.resumeSeedOnly) throw Error("Missing seed-only control");
  await client.resumeSeedOnly(ref, row => {
    if (row.ref.clientId !== ref.clientId || row.ref.nativeId !== ref.nativeId || row.state !== "inactive" ||
        !row.seedOnly || !row.complete || row.downloadedEver !== 0) throw Error("Seed changed before start");
    verify(row);
  });
}

// The caller holds the registration lock through activation and any protective
// stop. A stop needs proof of ownership even when permission to start is gone.
export async function activateLinkedSeed(
  client: Pick<SeedClient, "id" | "inspect" | "resumeSeedOnly"> & Partial<Pick<SeedClient, "quiesce">>,
  registration: OptimisticRegistration,
  records: Pick<CrossSeedRepo, "ownsOptimisticRegistration" | "bindRegistrationDigest">,
  assertActive: () => void,
  assertAllowed: () => void,
) {
  if (!client.quiesce) throw Error("Missing seed-only stop control");
  const { ref, location, plan, operationId } = registration;
  let digest = registration.registrationDigest;
  function owned(seen: TorrentSnapshot) {
    assertActive();
    if (!digest || client.id !== ref.clientId || !matchesTorrent(seen, ref, location) ||
        seen.registrationDigest !== digest || seen.sizeBytes !== plan.summary.totalBytes ||
        !records.ownsOptimisticRegistration(operationId)) throw Error("Unverified seed registration");
  }
  function protectedSeed(seen: TorrentSnapshot) {
    assertAllowed();
    owned(seen);
    if (!seen.seedOnly || seen.downloadedEver !== 0 || !seen.complete || seen.state === "downloading" ||
        seen.integrityError || (seen.errorKind && seen.errorKind !== "tracker"))
      throw Error("Unverified seed registration");
    if (seen.state === "checking") throw Error("Waiting for seed-only activation");
  }

  // A retry may be recovering a start whose acknowledgement was lost.
  let mayBeActive = !!digest;
  try {
    const seen = await client.inspect(ref, plan.candidate.files);
    digest ??= seen.registrationDigest;
    if (!digest) throw Error("Unverified seed registration");
    owned(seen);
    mayBeActive = seen.state !== "inactive";
    records.bindRegistrationDigest(operationId, digest);
    protectedSeed(seen);
    if (seen.state === "inactive") {
      mayBeActive = true;
      await startProtectedSeed(client, ref, protectedSeed);
    }
    const result = await client.inspect(ref, plan.candidate.files);
    protectedSeed(result);
    if (result.state !== "seeding") throw Error("Waiting for seed-only activation");
    return result;
  } catch (error) {
    if (mayBeActive) {
      assertActive();
      await client.quiesce(ref, owned);
    }
    throw error;
  }
}

/** Shared files must never take the writable download path, even during recovery. */
type SeedControlClient = Partial<Pick<TorrentClient,"recheck">> & Pick<SeedClient, "id" | "inspect" | "quiesce" | "removeRecord" | "forgetSeedOnlyIntent" | "resumeSeedOnly"> & {
  capabilities: Pick<SeedClient["capabilities"], "optimisticSeeding" | "readOnlySeeding">;
};

export function scopedSeedClient(client:SeedControlClient, registration:Pick<OptimisticRegistration,"ref"|"location">,
  active:()=>void, mode:"monitor"|"acquire"):SeedControlClient {
  const {id,capabilities:{optimisticSeeding,readOnlySeeding}} = client;
  const ref = {...registration.ref}, location = {...registration.location};
  const control = controlScope(client,{active,owned(value) {
    if (value.clientId !== ref.clientId || value.nativeId !== ref.nativeId)
      throw Error("Seed registration changed");
    return location;
  }});
  return {
    id,capabilities:{optimisticSeeding,readOnlySeeding},
    inspect:(value,files)=>control(value,pin=>client.inspect(pin,files)),
    quiesce:(value,guard)=>control(value,(pin,_,check)=>client.quiesce(pin,check(guard))),
    removeRecord:(value,guard)=>control(value,(pin,_,check)=>client.removeRecord(pin,check(guard))),
    forgetSeedOnlyIntent:client.forgetSeedOnlyIntent && ((value,expected)=>control(value,(pin,saved)=>{
      if (saved.rootId !== expected.rootId || saved.relativePath !== expected.relativePath)
        throw Error("Seed registration changed");
      return client.forgetSeedOnlyIntent!(pin,saved);
    })),
    ...((mode!=="monitor" || client.recheck) && {
      resumeSeedOnly:client.resumeSeedOnly && ((value,guard)=>control(value,(pin,_,check)=>client.resumeSeedOnly!(pin,check(guard)))),
    }),
    ...(mode === "monitor" && {
      recheck:client.recheck && ((value,guard)=>control(value,(pin,_,check)=>client.recheck!(pin,check(guard)))),
    }),
  };
}

export function seedControls(client: SeedControlClient,
  records: Pick<CrossSeedRepo, "ownsOptimisticRegistration" | "isIncompatible" | "completeOptimisticRemoval" | "markIncompatible">,
  registration: OptimisticRegistration,
  assertActive: () => void, layout: () => Promise<unknown>, blocked: () => boolean,
  item?: {transfer:Transfer; files:FileRecord[]; checkCurrent?():void}) {
  const { location, operationId, planId, plan } = registration;
  const ref = registration.ref;
  const locked = (send:()=>Promise<void>) => withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},send);
  let digest = registration.removalDigest ?? registration.registrationDigest;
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
    const seen = await client.inspect(ref,plan.candidate.files);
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
    observe:()=>inspect(false),
    identity:(seen:TorrentSnapshot)=>validate(seen,false),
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
