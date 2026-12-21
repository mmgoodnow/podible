import type { ReleaseHealthRepo } from "../media/release-health";
import type { TorrentSnapshot } from "../media/torrent-client";
import { realpath } from "node:fs/promises";
import type { TorrentRecord } from "@podible/lifecycle/registration";
import { ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { assertBoundTransfer, downloadDirectory, type Download, type Join, type Registration } from "../media/transfer-manager";
import { assignedGroup } from "./download-plan";
import type { DownloadLocation } from "../media/torrent-client";

type Saved = Pick<Download,"client"|"layout"|"acquisitionId"|"assertActive"> & {
  records: {
    torrent(clientId:string, hash:string): TorrentRecord | null;
    canInterruptDownload(id:number, acquisitionId:number): boolean;
    observeDownload(id:number, snapshot:TorrentSnapshot): void;
  };
  linked(): TorrentRecord[];
  downloadId:number; location:DownloadLocation; infoHash:string; shared:boolean;
};
type Binding = ReturnType<typeof binding>;
type Attachment = (Omit<Download, "intent" | "blocked" | "recordPick"> |
  Omit<Join,"blocked"|"recordPick"> & {eligible():boolean}) & Pick<Saved,"records"|"linked"> & {
  attempt: number;
  oversize?: boolean;
};

export function attachDownload<D extends Binding>(isBlocked:ReleaseHealthRepo["isOfferBlocked"], input: Attachment,
  bound:(binding:Binding, restored:boolean)=>D, refused?:(failure:RejectedRelease)=>void):Registration<Attachment,D|RejectedRelease,D> {
  const { attempt, records, client, metadata, layout, acquisitionId, assertActive } = input;
  assertActive();
  const intent = "join" in input ? input.intent : {
    location:input.pinned ?? {rootId:layout.rootId,relativePath:`acquisition-${acquisitionId}-${attempt}`},
    canonicalDownload:client.capabilities.canonicalDownloads,
  };
  const blocked = () => input.oversize || isBlocked({key:input.offerKey,infoHash:metadata.infoHash});
  const reject = (reason: "blocked" | "oversize" | "reuse" | "capacity", proof?: "bound" | "absent", detail?: string) => {
    if (blocked()) { reason = input.oversize ? "oversize" : "blocked"; detail = undefined; }
    else if ("join" in input) reason = "reuse";
    return input.pinned && proof ? new ReconciledRejection(reason,input.offerKey,metadata.infoHash,proof,detail)
      : new RejectedRelease(reason,input.offerKey,metadata.infoHash,detail);
  };
  return assignedGroup<Attachment,D,D>({
    parts:[input],
    prepare:part => ({
      ...part, intent, reject,
      blocked:() => blocked() || ("join" in part && !part.eligible()),
      recordPick(ref,location,downloadId,restored) {
        const shared = "join" in part || !records.canInterruptDownload(downloadId,acquisitionId);
        return bound(binding({...part,infoHash:ref.nativeId,location,downloadId,shared}),restored);
      },
    }),
  }, link => {
    if (blocked()) return reject("blocked","bound");
    link.control.assertActive();
    return link;
  }, refused);
}

export function assertDownloadBinding(input: Pick<Saved,"records"|"client"|"linked"|"downloadId"|"location"|"infoHash"> & {owner:string}) {
  const row = input.linked().find(d => d.id === input.downloadId);
  return assertBoundTransfer(row ?? null,input.downloadId,{clientId:input.client.id,nativeId:input.infoHash},input.location,input);
}

function binding(input:Saved) {
  const { records, client, layout, acquisitionId, downloadId } = input;
  const assertActive = () => {
    input.assertActive();
    return assertDownloadBinding({ ...input, owner: layout.owner });
  };
  const {location} = input;
  const sourceRoot = downloadDirectory(layout, location);
  const ref = { clientId: client.id, nativeId: input.infoHash };
  const control = { ref, location, records, owner: layout.owner, assertActive, acquisitionId, downloadId };
  // A second consumer vetoes interruption, not the original writer's
  // responsibility to start and seal. Pause and recheck revalidate exclusivity.
  return { ref, sourceRoot, control, location, shared: input.shared, storage:layout };
}

export async function restoreDownload(input:Saved) {
  const current = binding(input);
  current.control.assertActive();
  if (await realpath(current.sourceRoot) !== current.sourceRoot) throw new Error("Transfer directory changed");
  current.control.assertActive();
  return current;
}
