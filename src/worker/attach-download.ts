import type { BooksRepo } from "../repo";
import { realpath } from "node:fs/promises";
import type { TorrentRecord } from "../media/torrent-records-schema";
import { ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { assertBoundTransfer, downloadDirectory, type Download, type Join } from "../media/transfer-manager";
import { assignedGroup, type Registration } from "./download-plan";
import type { DownloadLocation } from "../media/torrent-client";
import type { DownloadClaim } from "../media/transfer-controls";

type Attachment = (Omit<Download, "intent" | "records" | "blocked"> |
  Omit<Join,"records"|"blocked"> & {eligible():boolean}) & {
  records: Download["records"] & DownloadClaim["records"] & Pick<BooksRepo["movies"],"downloads"|"observeDownload"> & {
    acquisition(id:number):{target_id:number}|null|undefined;
  };
  attempt: number;
};

type Binding = Awaited<ReturnType<typeof restoreDownload>>;
export function attachDownload<D>(ctx: {repo:Pick<BooksRepo,"releaseHealth">}, input: Attachment,
  bound:(binding:Binding)=>D, refused?:(failure:RejectedRelease)=>void):Registration<Attachment,Binding|RejectedRelease,D> {
  const { attempt, records, client, metadata, layout, acquisitionId, assertActive } = input;
  assertActive();
  const intent = "join" in input ? input.intent : {
    location:input.pinned ?? {rootId:layout.rootId,relativePath:`acquisition-${acquisitionId}-${attempt}`},
    canonicalDownload:client.capabilities.canonicalDownloads,
  };
  const blocked = () => ctx.repo.releaseHealth.isOfferBlocked({key:input.offerKey,infoHash:metadata.infoHash});
  const reject = (reason: "blocked" | "reuse" | "capacity", proof?: "bound" | "absent", detail?: string) => {
    if (blocked()) { reason = "blocked"; detail = undefined; }
    else if ("join" in input) reason = "reuse";
    return input.pinned && proof ? new ReconciledRejection(reason,input.offerKey,metadata.infoHash,proof,detail)
      : new RejectedRelease(reason,input.offerKey,metadata.infoHash,detail);
  };
  return assignedGroup<Attachment,Binding,D>({
    parts:[input],
    prepare:part => ({
      download:{...part,intent,blocked:() => blocked() || ("join" in part && !part.eligible())}, reject,
      registered({ref,location,existingId,reconciliation}) {
        if (blocked()) return reject("blocked",reconciliation);
        const shared = "join" in part || existingId !== null && !records.canInterruptDownload(existingId, acquisitionId);
        const row = records.torrent(ref.clientId, ref.nativeId);
        if (!row) throw new Error("Attached download no longer has a library binding");
        const target = records.acquisition(acquisitionId);
        if (!target) throw Error("Missing transfer acquisition");
        return binding({...part,infoHash:ref.nativeId,location,downloadId:row.id,shared,
          linked:() => records.downloads(target.target_id,acquisitionId)});
      },
    }),
  }, results=>bound(results[0]!), refused);
}

export function assertDownloadBinding(input: {
  records: Pick<Attachment["records"], "torrent">; client: Attachment["client"]; owner: string;
  linked: () => TorrentRecord[]; downloadId: number; location: DownloadLocation; infoHash: string;
}) {
  const row = input.records.torrent(input.client.id, input.infoHash);
  if (!input.linked().some(d => d.id === input.downloadId))
    throw new Error("Transfer no longer matches its saved binding");
  return assertBoundTransfer(row,input.downloadId,{clientId:input.client.id,nativeId:input.infoHash},input.location,input);
}

type Saved = Pick<Attachment,"records"|"client"|"layout"|"acquisitionId"|"assertActive"> & {
  linked:() => TorrentRecord[];
  downloadId:number; location:DownloadLocation; infoHash:string; shared:boolean;
};
function binding(input:Saved) {
  const { records, client, layout, acquisitionId, downloadId } = input;
  const assertActive = () => {
    input.assertActive();
    return assertDownloadBinding({ ...input, owner: layout.owner });
  };
  const location = assertActive();
  const sourceRoot = downloadDirectory(layout, location);
  const ref = { clientId: client.id, nativeId: input.infoHash };
  const control = { ref, location, records, owner: layout.owner, assertActive, acquisitionId, downloadId };
  // A second consumer vetoes interruption, not the original writer's
  // responsibility to start and seal. Pause and recheck revalidate exclusivity.
  return { ref, sourceRoot, control, location, shared: input.shared, storage:layout };
}

export async function restoreDownload(input:Saved) {
  const current = binding(input);
  if (await realpath(current.sourceRoot) !== current.sourceRoot) throw new Error("Transfer directory changed");
  current.control.assertActive();
  return current;
}
