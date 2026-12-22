import type { SealedSource } from "../media/download-observation";
import { downloadComplete } from "../media/download-lifecycle";
import { adoptReservedMembers } from "../media/download-members";
import { RejectedRelease, type acquisitionSubject } from "@podible/engine/acquisition";
import { candidateRejection } from "@podible/engine/rules";
import { importedFiles, type Coverage, type Inspection, type ItemScope } from "@podible/engine/item";
import type { ItemFamily } from "../media/item-family";
import type { PolicyFor } from "./family-policy";
import type { admission } from "./selection";
import type { ReleaseChoice, Selection } from "@podible/application/item-command";
import type { TorrentClient } from "../media/torrent-client";
import { downloadLocation, observedRegistration } from "../media/transfer-controls";
import { downloadDirectory } from "../media/transfer-manager";

export type Family = PolicyFor<"ordered"> & {
  sources:Pick<ItemFamily["sources"],"snapshot"|"listings"|"probe"|"inventory"|"destination">;
};
export type Assessment = {
  releaseHealth:Parameters<typeof admission>[0]["releaseHealth"];
  family:Family;
  subject:ReturnType<typeof acquisitionSubject<Family>>;
  scope:ItemScope;
};

export function blockedChoice({releaseHealth}:Pick<Assessment,"releaseHealth">,choice:ReleaseChoice) {
  const part = choice.parts.find(({release,transfer}) =>
    releaseHealth.isOfferBlocked({key:release.id,infoHash:transfer.nativeId}));
  if (part) return new RejectedRelease("blocked",part.release.id,part.transfer.nativeId);
}

export function assessChoice(input:Assessment,choice:ReleaseChoice,coverage?:Coverage) {
  const {scope,subject} = input;
  const failure = blockedChoice(input,choice);
  if (failure) return failure;
  const listings = choice.parts.map(({release}) => Object.freeze(release));
  function assess(item: ItemScope["items"][number], evidence: Inspection) {
    return subject.assess(item.id,listings,evidence,input.family.sources.probe(item.files,listings,evidence));
  }
  if (coverage) {
    const result = importedFiles({
      items:scope.items, coverage, mode:"complete", assess,
      reject:facts => candidateRejection("imported",scope.action === "upgrade",facts),
    });
    if ("rejection" in result) return new RejectedRelease(result.rejection,choice.parts[0].release.id);
    return;
  }
  for (const item of scope.items) {
    const reason = candidateRejection("release",scope.action === "upgrade",assess(item,{phase:"release"}));
    if (reason) return new RejectedRelease(reason,choice.parts[0].release.id);
  }
}

export async function inspectRegisteredMembers(
  { client, storage }: { client:Pick<TorrentClient,"id"|"files">; storage:{contentRoot:string;downloadRoot:string} },
  { transfer }: Selection, source: SealedSource, active: () => void,
) {
  active();
  const {row,reservation} = source;
  observedRegistration(row,transfer);
  const { contentRoot, downloadRoot: downloads } = storage;
  const location = downloadLocation(transfer);
  const sourceRoot = downloadDirectory({ downloadRoot: downloads, rootId: location.rootId }, location);
  if (!reservation?.ready || !reservation.sealed || client.id !== transfer.clientId ||
      reservation.clientId !== transfer.clientId || reservation.infoHash !== transfer.nativeId ||
      source.contentRoot !== contentRoot || source.sourceRoot !== sourceRoot ||
      reservation.contentRoot !== contentRoot || reservation.sourceRoot !== sourceRoot)
    throw Error("Unverified sealed registration");
  const ref = {clientId:transfer.clientId,nativeId:transfer.nativeId};
  const files = () => client.files(ref);
  if (!row.registrationDigest || !downloadComplete(row) || row.sizeBytes !== reservation.files.reduce((sum,file) => sum + file.size,0))
    throw Error("Unverified completed registration");
  const stored = await adoptReservedMembers({contentRoot,sourceRoot,downloads,reservation,active,files,initial:await files()});
  if (!stored.length) throw Error("Invalid inspected member selection");
  return stored;
}
