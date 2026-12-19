import { assertReadable, settledSeed } from "@podible/engine/observation";
import { assertDownloadIdentity, matchesTorrent } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "./torrent-records-schema";
import type { CrossSeedRepo, OptimisticRegistration } from "./cross-seed-state";
import { inspectIfPresent, TorrentNotFoundError, type DownloadLocation, type SeedClient, type TorrentClient, type TorrentRef, type TorrentSnapshot } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import type { RetirementStore } from "@podible/lifecycle/retirement";
import { executeRetirement, type RemovalProof } from "@podible/engine/retirement";
import type { FileRecord, ItemServices, Registration, Transfer } from "./item-family";

export function downloadLocation(ref:TorrentRef) {
  return {rootId:"items",relativePath:"transfer-"+ref.nativeId};
}

function registrationIdentity(registration: Registration, expected: Transfer, seedOnly: boolean) {
  const actual = registration.ref;
  if (registration.owned !== true || actual.id !== expected.id || actual.clientId !== expected.clientId ||
      actual.nativeId !== expected.nativeId) throw new Error("Unverified transfer ownership");
  if (registration.seedOnly !== seedOnly) throw new Error("Transfer mode changed");
  if (!seedOnly) assertDownloadIdentity(registration,expected,downloadLocation(expected));
  return registration;
}

export function observedRegistration(registration: Registration, expected: Transfer, seedOnly: boolean) {
  registrationIdentity(registration,expected,seedOnly);
  if (registration.integrityError) throw new Error("Unverified registration files");
  return registration;
}

export function ownedRegistration(registration: Registration, expected: Transfer, seedOnly: boolean) {
  observedRegistration(registration,expected,seedOnly);
  assertReadable(registration);
  return registration;
}

function sameFiles(files: FileRecord[], expected: FileRecord[]) {
  const originals = new Map(expected.map(file => [file.id,file]));
  return files.length > 0 && files.length === originals.size && new Set(files.map(f => f.id)).size === files.length &&
    files.every(f => originals.get(f.id)?.path === f.path && originals.get(f.id)?.sizeBytes === f.sizeBytes);
}

/** Null is confirmed absence, not a transport failure. Only an earlier
 * committed intent allows absence to stand in for an acknowledgement. */
export function retireRegistration(services: Pick<ItemServices,"client"|"removeRecord">, input: {
  transfer: Transfer; operationId: string; store: RetirementStore; workId:string; files(): FileRecord[]; seedOnly(): boolean;
  assertActive(): void;
}) {
  const {transfer,operationId} = input;
  return withRegistrationLock({clientId:transfer.clientId,infoHash:transfer.nativeId}, async () => {
    input.assertActive();
    const removal = input.store.removal(input.workId,transfer,operationId);
    const evidence = (row: Registration): RemovalProof | null => {
      ownedRegistration(row,transfer,input.seedOnly());
      if (!settledSeed(row.state,row.complete) || !sameFiles(row.files,input.files()) ||
          row.seedSeconds === null || !row.trackerSetDigest) return null;
      return { registration:row.registrationDigest, trackers:row.trackerSetDigest,
        announcedAt:[...row.announcedAt], seedSeconds:row.seedSeconds };
    };
    const result = await executeRetirement({
      prior:removal.prior, advance:removal.advance, active:input.assertActive,
      async observe() {
        const current = await inspectIfPresent(services.client,transfer);
        input.assertActive();
        if (current === null) return {kind:"absent"};
        return {
          kind:"present",observed:evidence(current),obligation:"minimum",seedFloor:() => 0,
          plan:removal.plan,eligible:removal.eligible,
          remove:(_,authorize) => services.removeRecord(transfer,operationId + ":" + transfer.id,fresh => authorize(evidence(fresh))),
          confirmAbsent:async () => await inspectIfPresent(services.client,transfer) === null,
        };
      },
    });
    if ("interruption" in result && result.interruption) throw result.interruption.error;
    return result.status === "retired" || result.status === "aborted";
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

/** Shared files must never take the writable download path, even during recovery. */
export function seedControls(client: SeedClient, records: CrossSeedRepo, registration: OptimisticRegistration,
  assertActive: () => void, layout: () => Promise<unknown>, blocked: () => boolean,
  item?: {transfer:Transfer; files:FileRecord[]; checkCurrent?():void}) {
  const { location, operationId, planId, plan } = registration;
  const ref = item?.transfer ?? registration.ref;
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
      const row = seen as Registration;
      if (row.owned !== true || row.ref.id !== item.transfer.id || !row.registrationDigest || !sameFiles(row.files,item.files))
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
    const seen = await client.inspect(ref);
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
