import { downloadDescriptor } from "../media/release-retrieval";
import { assertVideoStorage } from "../media/video-storage";
import { recoverMissingTorrentSource } from "../media/recovery-source";
import { finishAttachedDownload } from "./media-completion";
import { registrationReference } from "../media/offers";
import type { BooksRepo } from "../repo";
import { realpath } from "node:fs/promises";
import { torrentLocation, type TorrentRecord } from "../media/torrent-records-schema";
import { ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { downloadDirectory, registerLibraryDownload, type BlockedRegistration } from "../media/transfer-manager";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import type { DownloadClaim } from "../media/transfer-controls";
import { checkDownloadAdmission, withRegistrationLock } from "../media/torrent-use";
import { durableStep, type WorkerContext } from "./context";

type Registration = Parameters<typeof registerLibraryDownload>[1];
type Attachment = Omit<Registration, "intent" | "records" | "blocked"> & {
  records: Registration["records"] & DownloadClaim["records"] & { observeDownload(id: number, seen: TorrentSnapshot): void };
  attempt: number;
  prefix: string;
};
type Receipt = TorrentRef | { ref: TorrentRef; location: DownloadLocation; shared?: boolean; reconciliation?: "bound" }
  | BlockedRegistration
  | (({ noSpace: string; reconciliation?: "absent" } | { promotionSkipped: true; reconciliation?: "bound" | "absent" })
    & { key?: string; infoHash?: string });

type Descriptor = Parameters<typeof downloadDescriptor>;
type Completion = Parameters<typeof finishAttachedDownload>[2];
type Metadata = Registration["metadata"];
type TransferRun = {
  ctx: WorkerContext;
  services: { client: Completion["client"]; fetchMetainfo: Descriptor[4]; timing?: { pollMs?: number } };
  repo: Attachment["records"];
  acquisition: { id: number; reason: Parameters<BooksRepo["releaseInbox"]["recordPick"]>[3] };
  target: { id: number };
  history: { excludes(key: string, hash: string): boolean };
  active(): void;
  emit(key: string, stage: "replacing" | "downloading", message: string): void;
};
type Plan = { prefix: string; attempt: number };

export function videoTransfer(run: TransferRun, media: Descriptor[1], layout: Attachment["layout"],
  maxBytes: number | null | undefined, rediscover?: Descriptor[5]) {
  const { ctx, services, repo: records, acquisition, active, emit } = run;
  const { client } = services;
  const { contentRoot } = layout;
  const acquisitionId = acquisition.id;

  async function register<T extends "done" = never>(release: Descriptor[3], { prefix, attempt }: Plan, policy: {
    validate?(metadata: Metadata): Promise<RejectedRelease | T | undefined>;
    requireReuse?: (metadata: Metadata) => Registration["requireReuse"];
    pin?(location: DownloadLocation, cache: NonNullable<ReturnType<typeof registrationReference>>): void;
    bind(ref: TorrentRef, location: DownloadLocation, id: number, metadata: Metadata, shared: boolean): void;
  }) {
    const { key, provider, inboxId } = release.offer;
    // A pinned add must reach reconciliation even if the release was since blocked.
    if (!("cache" in release) && ctx.repo.releaseHealth.isOfferBlocked(release.offer))
      return new RejectedRelease("blocked", key, release.offer.infoHash ?? undefined);
    const { metainfo, metadata } = await downloadDescriptor(ctx, media, prefix, release,
      current => services.fetchMetainfo(current), rediscover);
    active();
    const { infoHash } = metadata;
    if (!("cache" in release) && (run.history.excludes(key, infoHash) || ctx.repo.releaseHealth.isOfferBlocked({ key, infoHash }))) {
      emit(`${attempt}:nuked-metainfo`, "replacing", "Torrent was previously rejected; trying another release");
      return new RejectedRelease("blocked", key, infoHash);
    }
    if (metadata.size > (maxBytes ?? Infinity)) {
      emit(`${attempt}:oversize`, "replacing", "Release exceeds the configured size limit; trying another release");
      return new RejectedRelease("oversize", key, infoHash);
    }
    const rejected = await policy.validate?.(metadata);
    if (rejected) return rejected;
    const registered = await attachDownload(ctx, {
      prefix, attempt, client, records, layout, acquisitionId, offerKey: key, metainfo, metadata,
      assertActive: active, pinned: "cache" in release ? release.location : undefined, requireReuse: policy.requireReuse?.(metadata),
      checkStorage: () => assertVideoStorage(ctx.repo, contentRoot),
      currentMetainfo: () => ctx.repo.trackerAnnounces.currentMetainfo(provider, metainfo),
      beforeAdd(location) {
        active();
        if ("cache" in release) {
          if (location.rootId !== release.location.rootId || location.relativePath !== release.location.relativePath)
            throw new Error("Registration moved before reconciliation");
          return;
        }
        const { pin } = policy;
        if (pin) ctx.repo.transaction(() => {
          const cache = registrationReference(ctx.repo, release.offer, metainfo, infoHash);
          if (!cache) throw new Error("Cannot pin registration metadata");
          pin(location, cache);
        });
      },
      recordPick(ref, location, id) {
        ctx.repo.releaseInbox.recordPick(inboxId, media, run.target.id, acquisition.reason);
        policy.bind(ref, location, id, metadata, !records.canInterruptDownload(id, acquisitionId));
      },
    });
    if (!(registered instanceof RejectedRelease)) return { ...registered, metadata };
    if (registered.reason === "capacity" && registered.detail)
      emit(`${attempt}:disk-space`, "replacing", registered.detail);
    return registered;
  }

  async function observe(attachment: { control: Completion["claim"]; sourceRoot: string; shared?: boolean;
    metadata: Metadata; offer: { key: string; title: string } }, { attempt, prefix }: Plan,
    options: Pick<Completion, "stallStep" | "stallMs" | "observation" | "guardedResume"> & {
      recover?: boolean; finishPackWait?: () => void;
    }) {
    const { control: claim, sourceRoot, shared, metadata, offer } = attachment;
    const { recover, finishPackWait, ...watch } = options;
    if (recover && !shared) await recoverMissingTorrentSource({ ctx, client, claim, sourceRoot, metadata, prefix });
    emit(`${attempt}:downloading`, "downloading", `Downloading ${offer.title}`);
    const complete = await finishAttachedDownload(ctx, finishPackWait ? `${prefix}:shared-pack` : prefix, {
      ...watch, client, claim, contentRoot, sourceRoot, shared, pollMs: services.timing?.pollMs,
    });
    finishPackWait?.();
    if (complete) return;
    if (finishPackWait) return new RejectedRelease("coverage", offer.key, claim.ref.nativeId);
    emit(`${attempt}:stalled`, "replacing",
      "Download stalled; retained its data and looking for a different release");
    return new RejectedRelease("stalled", offer.key, claim.ref.nativeId);
  }
  return { register, observe };
}

export async function attachDownload(ctx: Pick<WorkerContext, "execution"> & {
  repo: Parameters<typeof registerLibraryDownload>[0] & Pick<BooksRepo,"releaseHealth">;
}, input: Attachment) {
  const { prefix, attempt, records, client, metadata, layout, acquisitionId, assertActive } = input;
  const saved = await durableStep<Registration["intent"] | DownloadLocation>(ctx, `${prefix}:download-intent`, () => {
    const previous = records.torrent(client.id, metadata.infoHash);
    const location: DownloadLocation = previous ? JSON.parse(previous.location_json)
      : { rootId: layout.rootId, relativePath: `acquisition-${acquisitionId}-${attempt}` };
    return { location, canonicalDownload: !previous && Boolean(client.capabilities.canonicalDownloads) };
  });
  // Older jobs saved the bare location and the bare daemon reference.
  const intent = "location" in saved ? saved : { location: saved };
  const blocked = () => ctx.repo.releaseHealth.isOfferBlocked({key:input.offerKey,infoHash:metadata.infoHash});
  const receipt = await durableStep<Receipt>(ctx, `${prefix}:snatch`, async () => {
    const result = await registerLibraryDownload(ctx.repo, { ...input, intent, blocked });
    if ("blocked" in result) return result;
    const source = { key: input.offerKey, infoHash: metadata.infoHash };
    if ("skipped" in result) return { promotionSkipped: true, ...source, reconciliation: result.reconciliation };
    if ("noSpace" in result) return { ...result, ...source };
    const { ref, location, existingId } = result;
    const shared = existingId !== null && !records.canInterruptDownload(existingId, acquisitionId);
    return { ref, location, shared, reconciliation: result.reconciliation };
  });
  const reject = (reason: "blocked" | "reuse" | "capacity", detail?: string) => {
    // Legacy refusals and pre-add skips cannot settle an interrupted add.
    const proof = "reconciliation" in receipt && receipt.reconciliation;
    if (input.pinned && (proof === "bound" || proof === "absent")) {
      if (("promotionSkipped" in receipt || "noSpace" in receipt) &&
          (receipt.key !== input.offerKey || receipt.infoHash !== metadata.infoHash))
        throw new Error("Registration receipt changed identity");
      return new ReconciledRejection(reason, input.offerKey, metadata.infoHash, proof, detail);
    }
    return new RejectedRelease(reason, input.offerKey, metadata.infoHash, detail);
  };
  if ("blocked" in receipt || blocked()) return reject("blocked");
  if ("noSpace" in receipt) return reject("capacity", receipt.noSpace);
  if ("promotionSkipped" in receipt) {
    if (!input.requireReuse) throw new Error("Unexpected promotion receipt");
    return reject("reuse");
  }
  const ref = "ref" in receipt ? receipt.ref : receipt;
  const location = "ref" in receipt ? receipt.location : intent.location;
  const sourceRoot = downloadDirectory(layout, location);
  const row = records.torrent(ref.clientId, ref.nativeId);
  if (!row) throw new Error("Attached download no longer has a library binding");
  const control = { ref, location, assertActive, records, owner: layout.owner, downloadId: row.id, acquisitionId };
  return { ref, location, sourceRoot, control, shared: "ref" in receipt && receipt.shared };
}

export function assertDownloadBinding(input: {
  records: Pick<Attachment["records"], "torrent">; client: Attachment["client"]; owner: string;
  linked: () => TorrentRecord[]; downloadId: number; location: DownloadLocation; infoHash: string;
}) {
  const row = input.records.torrent(input.client.id, input.infoHash);
  const location = row && torrentLocation(JSON.parse(row.location_json));
  if (!row || row.id !== input.downloadId || !input.linked().some(d => d.id === input.downloadId) ||
      row.ownership_tag !== input.owner || row.client_id !== input.client.id || row.native_id !== input.infoHash ||
      !location || location.rootId !== input.location.rootId || location.relativePath !== input.location.relativePath)
    throw new Error("Transfer no longer matches its saved binding");
  return location;
}

/** An existing transfer needs a consumer, never another daemon add. Check
 * the original ownership and commit the new link and checkpoint together. */
export async function joinDownload(repo: BooksRepo, input: {
  records: Attachment["records"]; client: Attachment["client"]; layout: Attachment["layout"];
  acquisitionId: number; downloadId: number; ref: TorrentRef; location: DownloadLocation;
  offerKey: string; assertActive(): void; eligible(): boolean; linked(): TorrentRecord[]; checkpoint(): void;
}) {
  const {ref,location,records,client,layout,acquisitionId,downloadId,assertActive,offerKey} = input;
  const identity = {clientId:ref.clientId,infoHash:ref.nativeId};
  return withRegistrationLock(identity, async () => {
    assertActive();
    if (ref.clientId !== client.id) throw new Error("Cannot join a different torrent client");
    const sourceRoot = downloadDirectory(layout,location);
    if (await realpath(sourceRoot) !== sourceRoot) throw new Error("Transfer directory changed");
    return repo.transaction(() => {
      assertActive();
      if (!input.eligible()) return null;
      checkDownloadAdmission(repo,identity);
      repo.releaseHealth.assertEligible(offerKey,ref.nativeId);
      assertDownloadBinding({...input,owner:layout.owner,infoHash:ref.nativeId});
      if (records.bindDownload(acquisitionId,ref,location,offerKey) !== downloadId)
        throw new Error("Shared transfer changed while attaching");
      input.checkpoint();
      const control = {ref,location,records,owner:layout.owner,downloadId,acquisitionId,assertActive};
      return {ref,location,control,sourceRoot,shared:true as const};
    });
  });
}

/** A saved attachment authorizes observation only after both the acquisition
 * link and current binding agree. Never turn a passive attachment into an
 * exclusive one just because another consumer finished during downtime. */
export async function restoreDownload(input: Pick<Attachment, "records" | "client" | "layout" | "acquisitionId" | "assertActive"> & {
  linked: () => TorrentRecord[]; downloadId: number; location: DownloadLocation; infoHash: string; shared: boolean;
}) {
  const { records, client, layout, acquisitionId, assertActive, downloadId } = input;
  const binding = () => {
    assertActive();
    return assertDownloadBinding({ ...input, owner: layout.owner });
  };
  const location = binding();
  const sourceRoot = downloadDirectory(layout, location);
  if (await realpath(sourceRoot) !== sourceRoot) throw new Error("Transfer directory changed");
  binding();
  const ref = { clientId: client.id, nativeId: input.infoHash };
  const control = { ref, location, records, owner: layout.owner, assertActive, acquisitionId, downloadId };
  // A second consumer vetoes interruption, not the original writer's
  // responsibility to start and seal. Pause and recheck revalidate exclusivity.
  return { ref, sourceRoot, control, location, shared: input.shared };
}
