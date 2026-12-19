import type { BooksRepo } from "../repo";
import { realpath } from "node:fs/promises";
import { torrentLocation, type TorrentRecord } from "../media/torrent-records-schema";
import { ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { downloadDirectory, type Download, type Join } from "../media/transfer-manager";
import { assignedGroup, type Registration } from "./download-plan";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import type { DownloadClaim } from "../media/transfer-controls";

type Attachment = (Omit<Download, "intent" | "records" | "blocked"> |
  Omit<Join,"records"|"blocked"> & {eligible():boolean}) & {
  records: Download["records"] & DownloadClaim["records"] & { observeDownload(id: number, seen: TorrentSnapshot): void };
  attempt: number;
};

type Binding = Awaited<ReturnType<typeof restoreDownload>>;
export function attachDownload<D>(ctx: {repo:Pick<BooksRepo,"releaseHealth">}, input: Attachment,
  bound:(binding:Binding)=>D, refused?:(failure:RejectedRelease)=>void):Registration<Attachment,Binding|RejectedRelease,D> {
  const { attempt, records, client, metadata, layout, acquisitionId, assertActive } = input;
  assertActive();
  const previous = records.torrent(client.id, metadata.infoHash);
  const intent = "join" in input ? input.intent : {
    location:previous ? torrentLocation(JSON.parse(previous.location_json))
      : {rootId:layout.rootId,relativePath:`acquisition-${acquisitionId}-${attempt}`},
    canonicalDownload:!previous && Boolean(client.capabilities.canonicalDownloads),
  };
  const blocked = () => ctx.repo.releaseHealth.isOfferBlocked({key:input.offerKey,infoHash:metadata.infoHash});
  const reject = (reason: "blocked" | "reuse" | "capacity", proof?: "bound" | "absent", detail?: string) => {
    if ("join" in input && !blocked()) reason = "reuse";
    if (reason !== "blocked" && blocked()) {
      reason = "blocked";
      detail = undefined;
    }
    if (input.pinned && proof) {
      return new ReconciledRejection(reason, input.offerKey, metadata.infoHash, proof, detail);
    }
    return new RejectedRelease(reason, input.offerKey, metadata.infoHash, detail);
  };
  return assignedGroup<Attachment,Binding,D>({
    parts:[input],
    prepare:part => ({
      download:{...part,intent,blocked:() => blocked() || ("join" in part && !part.eligible())}, reject,
      registered({ref,location,existingId,reconciliation}) {
        if (blocked()) return reject("blocked",reconciliation);
        const shared = "join" in part || existingId !== null && !records.canInterruptDownload(existingId, acquisitionId);
        const sourceRoot = downloadDirectory(layout, location);
        const row = records.torrent(ref.clientId, ref.nativeId);
        if (!row) throw new Error("Attached download no longer has a library binding");
        const control = { ref, location, assertActive, records, owner: layout.owner, downloadId: row.id, acquisitionId };
        return { ref, location, sourceRoot, control, shared };
      },
    }),
  }, results=>bound(results[0]!), refused);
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
