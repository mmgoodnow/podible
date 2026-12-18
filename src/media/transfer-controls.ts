import { assertReadable, settledSeed } from "@podible/engine/observation";
import { matchesTorrent } from "./download-lifecycle";
import { torrentLocation, type TorrentRecord } from "./torrent-records-schema";
import type { CrossSeedRepo, OptimisticRegistration } from "./cross-seed-state";
import { TorrentNotFoundError, type DownloadLocation, type TorrentClient, type TorrentRef, type TorrentSnapshot } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import { retireRecord, type ClaimRemoval, type RemovalProof } from "@podible/engine/retirement";
import type { FileRecord, ItemServices, Registration, Transfer } from "./item-family";

export function observedRegistration(registration: Registration, expected: Transfer, seedOnly: boolean) {
  const actual = registration.transfer;
  if (registration.owned !== true || actual.id !== expected.id || actual.clientId !== expected.clientId ||
      actual.nativeId !== expected.nativeId) throw new Error("Unverified transfer ownership");
  if (registration.integrityError) throw new Error("Unverified registration files");
  if (registration.seedOnly !== seedOnly) throw new Error("Transfer mode changed");
  return registration;
}

export function ownedRegistration(registration: Registration, expected: Transfer, seedOnly: boolean) {
  observedRegistration(registration,expected,seedOnly);
  assertReadable(registration);
  return registration;
}

export function sameFiles(files: FileRecord[], expected: FileRecord[]) {
  const originals = new Map(expected.map(file => [file.id,file]));
  return files.length > 0 && files.length === originals.size && new Set(files.map(f => f.id)).size === files.length &&
    files.every(f => originals.get(f.id)?.path === f.path && originals.get(f.id)?.sizeBytes === f.sizeBytes);
}

/** Null is confirmed absence, not a transport failure. Only an earlier
 * committed intent allows absence to stand in for an acknowledgement. */
export function retireRegistration(client: Pick<ItemServices,"observe"|"removeRecord">, input: {
  transfer: Transfer; operationId: string; pending: boolean; files(): FileRecord[]; seedOnly(): boolean;
  assertActive(): void; claim: ClaimRemoval; finish(): void;
}) {
  const {transfer,operationId} = input;
  return withRegistrationLock({clientId:transfer.clientId,infoHash:transfer.nativeId}, async () => {
    input.assertActive();
    const current = await client.observe(transfer);
    input.assertActive();
    const evidence = (row: Registration): RemovalProof | null => {
      ownedRegistration(row,transfer,input.seedOnly());
      if (!settledSeed(row.state,row.complete) || !sameFiles(row.files,input.files()) ||
          row.seedSeconds === null || !row.trackerSetDigest) return null;
      return { registration:row.registrationDigest, trackers:row.trackerSetDigest,
        announcedAt:[...row.announcedAt], seedSeconds:row.seedSeconds };
    };
    const result = await retireRecord({
      dispatchedBefore:input.pending,active:input.assertActive,finish:input.finish,
      record:current === null ? null : {
        observed:evidence(current),obligation:"minimum",seedFloor:() => 0,claim:input.claim,
        remove:authorize => client.removeRecord(transfer,operationId + ":" + transfer.id,fresh => authorize(evidence(fresh))),
        confirmAbsent:async () => await client.observe(transfer) === null,
      },
    });
    if (result.status === "interrupted") throw result.error;
    return result.status === "retired";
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
type Withdrawal = Managed & { records: { canPauseWithdrawnDownload(id: number): boolean } };

function exclusive(input: DownloadClaim | Withdrawal) {
  const { ref, location, records, downloadId } = input;
  input.assertActive();
  const row = records.torrent(ref.clientId, ref.nativeId);
  if (!row || row.id !== downloadId || row.ownership_tag !== input.owner) return false;
  const current = torrentLocation(JSON.parse(row.location_json));
  if (current.rootId !== location.rootId || current.relativePath !== location.relativePath) return false;
  return "acquisitionId" in input
    ? input.records.canInterruptDownload(downloadId, input.acquisitionId)
    : input.records.canPauseWithdrawnDownload(downloadId);
}

type Pause = (DownloadClaim & { observed: TorrentSnapshot }) | Withdrawal;

export async function reconcileWithdrawals(client: TorrentClient, owner: string,
  records: Withdrawal["records"] & { withdrawalCandidates(client: string): TorrentRecord[] },
  assertActive: () => void) {
  for (const row of records.withdrawalCandidates(client.id)) {
    assertActive();
    if (row.ownership_tag !== owner || !records.canPauseWithdrawnDownload(row.id)) continue;
    await pauseIfUnneeded(client, {
      ref: { clientId: row.client_id, nativeId: row.native_id }, location: torrentLocation(JSON.parse(row.location_json)),
      records, owner, downloadId: row.id, assertActive,
    });
  }
}

/** A saved stall or withdrawal is evidence, not continuing permission to pause. */
export function pauseIfUnneeded(client: Pick<TorrentClient, "id" | "inspect" | "quiesce">, input: Pause) {
  const { ref } = input;
  return withRegistrationLock({ clientId: ref.clientId, infoHash: ref.nativeId }, async () => {
    if (client.id !== ref.clientId || !exclusive(input)) return;
    const fresh = await client.inspect(ref).catch(error => {
      if (!("observed" in input) && error instanceof TorrentNotFoundError) return null;
      throw error;
    });
    if (!fresh) return;
    assertIdentity(client, input, fresh);
    if (fresh.seedOnly || fresh.complete || fresh.state === "seeding" || fresh.state === "inactive") return;
    if ("observed" in input) {
      // Verification is not a stall. Withdrawal, however, must revoke a
      // deferred start before the client begins fetching missing pieces.
      if (fresh.state === "checking") return;
      assertIdentity(client, input, input.observed);
      if (input.observed.seedOnly || fresh.bytesDone === null || fresh.bytesDone !== input.observed.bytesDone ||
        (fresh.downloadBytesPerSecond ?? 0) > 0) return;
    }
    if (exclusive(input)) await client.quiesce(ref);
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
export function seedControls(client: TorrentClient, records: Pick<CrossSeedRepo,
  "ownsOptimisticRegistration" | "markIncompatible" | "isIncompatible" | "completeOptimisticRemoval">,
  registration: OptimisticRegistration, assertActive: () => void) {
  const { ref, location, operationId, planId, plan } = registration;
  function owned() {
    assertActive();
    if (client.id !== ref.clientId || !records.ownsOptimisticRegistration(operationId))
      throw new Error("Optimistic registration ownership changed");
  }
  function validate(seen: TorrentSnapshot, requireProtection = true) {
    assertIdentity(client, { ref, location, assertActive }, seen);
    if (seen.sizeBytes !== plan.summary.totalBytes || (requireProtection && !seen.seedOnly))
      throw new Error("Optimistic daemon layout or protection changed");
  }
  async function inspect() {
    owned();
    const seen = await client.inspect(ref);
    validate(seen);
    return seen;
  }
  async function confirmAbsent() {
    owned();
    await client.forgetSeedOnlyIntent?.(ref, location);
    owned();
    records.completeOptimisticRemoval(operationId);
  }
  return {
    async pause(seen: TorrentSnapshot) {
      // A lost no-download flag is itself a reason to stop the exact owned record.
      validate(seen, false);
      owned();
      await client.quiesce(ref);
    },
    async startSeeding(seen: TorrentSnapshot) {
      validate(seen);
      owned();
      if (!client.resumeSeedOnly || !client.capabilities.readOnlySeeding)
        throw new Error("Client lost seed-only support");
      if (seen.state === "inactive" && seen.complete && !seen.integrityError &&
        seen.errorKind !== "storage" && seen.errorKind !== "unknown") await client.resumeSeedOnly(ref);
    },
    /** Caller holds the registration lock. Only a proven mismatch authorizes record-only removal. */
    async reconcileMismatch(validateLayout: () => Promise<unknown>, mismatch?: TorrentSnapshot) {
      const pending = registration.status === "removing" && records.isIncompatible(ref.nativeId, planId);
      const claim = () => {
        owned();
        records.markIncompatible(ref.nativeId, planId, "Client reported a piece mismatch for this source layout",operationId);
      };
      if (pending) claim();
      let seen;
      try { seen = await inspect(); }
      catch (error) {
        if (!pending || !(error instanceof TorrentNotFoundError)) throw error;
        return confirmAbsent();
      }
      if (mismatch) validate(mismatch);
      if (!pending) {
        if ((mismatch ?? seen).integrityError !== "piece-mismatch") return;
        claim();
      }
      owned();
      await client.quiesce(ref);
      await validateLayout();
      await inspect();
      owned();
      await client.removeRecord(ref);
      try { await inspect(); }
      catch (error) {
        if (!(error instanceof TorrentNotFoundError)) throw error;
        return confirmAbsent();
      }
      throw new Error("Optimistic record removal is not yet confirmed");
    },
  };
}
