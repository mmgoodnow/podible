import type { BooksRepo } from "../repo";
import { realpath } from "node:fs/promises";
import { torrentLocation, type TorrentRecord } from "../media/torrent-records-schema";
import { ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { downloadDirectory, type Download } from "../media/transfer-manager";
import type { Registration } from "./download-plan";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import type { DownloadClaim } from "../media/transfer-controls";
import { withRegistrationLock } from "../media/torrent-use";

type Attachment = Omit<Download, "intent" | "records" | "blocked"> & {
  records: Download["records"] & DownloadClaim["records"] & { observeDownload(id: number, seen: TorrentSnapshot): void };
  attempt: number;
};

type Binding = Awaited<ReturnType<typeof restoreDownload>>;
export function attachDownload<D>(ctx: {repo:Pick<BooksRepo,"releaseHealth">}, input: Attachment,
  bound:(binding:Binding)=>D, refused?:(failure:RejectedRelease)=>void):Registration<Attachment,Binding|RejectedRelease,D> {
  const { attempt, records, client, metadata, layout, acquisitionId, assertActive } = input;
  assertActive();
  const previous = records.torrent(client.id, metadata.infoHash);
  const locationIntent: DownloadLocation = previous ? JSON.parse(previous.location_json)
    : { rootId: layout.rootId, relativePath: `acquisition-${acquisitionId}-${attempt}` };
  const intent = { location: locationIntent, canonicalDownload: !previous && Boolean(client.capabilities.canonicalDownloads) };
  const blocked = () => ctx.repo.releaseHealth.isOfferBlocked({key:input.offerKey,infoHash:metadata.infoHash});
  const reject = (reason: "blocked" | "reuse" | "capacity", proof?: "bound" | "absent", detail?: string) => {
    if (reason !== "blocked" && blocked()) {
      reason = "blocked";
      detail = undefined;
    }
    if (input.pinned && proof) {
      return new ReconciledRejection(reason, input.offerKey, metadata.infoHash, proof, detail);
    }
    return new RejectedRelease(reason, input.offerKey, metadata.infoHash, detail);
  };
  return {
    parts:[input],
    prepare:part => ({
      download:{...part,intent,blocked}, reject,
      registered({ref,location,existingId,reconciliation}) {
        if (blocked()) return reject("blocked",reconciliation);
        const shared = existingId !== null && !records.canInterruptDownload(existingId, acquisitionId);
        const sourceRoot = downloadDirectory(layout, location);
        const row = records.torrent(ref.clientId, ref.nativeId);
        if (!row) throw new Error("Attached download no longer has a library binding");
        const control = { ref, location, assertActive, records, owner: layout.owner, downloadId: row.id, acquisitionId };
        return { ref, location, sourceRoot, control, shared };
      },
    }),
    rejected:result => result instanceof RejectedRelease,
    complete({results,assertAssigned}) {
      const result = results[0]!;
      if (result instanceof RejectedRelease) {
        refused?.(result);
        return result;
      }
      assertAssigned();
      return bound(result);
    },
  };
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
      repo.registrations.assertWritable(identity);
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
