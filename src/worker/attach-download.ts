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
