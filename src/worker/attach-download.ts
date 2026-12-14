import { realpath } from "node:fs/promises";
import { torrentLocation, type TorrentRecord } from "../media/torrent-records-schema";
import { downloadDirectory, registerLibraryDownload } from "../media/transfer-manager";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import type { DownloadClaim } from "../media/transfer-controls";
import { durableStep, type WorkerContext } from "./context";

type Registration = Parameters<typeof registerLibraryDownload>[1];
type Attachment = Omit<Registration, "intent" | "records"> & {
  records: Registration["records"] & DownloadClaim["records"] & { observeDownload(id: number, seen: TorrentSnapshot): void };
  attempt: number;
  prefix: string;
};
type Receipt = TorrentRef | { ref: TorrentRef; location: DownloadLocation; shared?: boolean }
  | { noSpace: string } | { promotionSkipped: true };

export async function attachDownload(ctx: Pick<WorkerContext, "execution"> & {
  repo: Parameters<typeof registerLibraryDownload>[0];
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
  const receipt = await durableStep<Receipt>(ctx, `${prefix}:snatch`, async () => {
    const result = await registerLibraryDownload(ctx.repo, { ...input, intent });
    if ("skipped" in result) return { promotionSkipped: true };
    if ("noSpace" in result) return result;
    const { ref, location, existingId } = result;
    const shared = existingId !== null && records.hasOtherUnfinishedDownload(existingId, acquisitionId);
    return { ref, location, shared };
  });
  if ("noSpace" in receipt || "promotionSkipped" in receipt) return receipt;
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
  return { ref, sourceRoot, control, location,
    shared: input.shared || records.hasOtherUnfinishedDownload(downloadId, acquisitionId) };
}
