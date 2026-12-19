import path from "node:path";
import { finalizedCanonicalObject, readCanonicalDownload } from "../media/canonical-download";
import type { SealedSource } from "../media/download-observation";
import { downloadComplete } from "../media/download-lifecycle";
import { adoptReservedMembers, inspectDownloadMembers } from "../media/download-members";
import type { FileRecord, ItemServices, Selection } from "../media/item-family";
import { downloadLocation, observedRegistration, sameFiles } from "../media/transfer-controls";
import { downloadDirectory } from "../media/transfer-manager";

export async function verifyOriginalMembers({contentRoot,downloadRoot:downloads}:ItemServices["storage"],
  ref:Selection["transfer"], members:{index:number; path:string; size:number}[], expected:FileRecord[]) {
  const location = downloadLocation(ref);
  const sourceRoot = downloadDirectory({downloadRoot:downloads,rootId:location.rootId},location);
  const plan = await readCanonicalDownload(contentRoot,sourceRoot);
  if (!plan?.sealed || plan.infoHash !== ref.nativeId || plan.clientId !== ref.clientId ||
      members.some(member => plan.files[member.index]?.size !== member.size))
    throw Error("Registration inventory changed");
  await inspectDownloadMembers({contentRoot,downloads,sourceRoot,files:members,manifest:plan.files});
  const files = plan.files.flatMap(file => file.relativePath
    ? [{id:file.id,path:path.join(contentRoot,file.relativePath),sizeBytes:file.size}] : []);
  if (!sameFiles(files,expected)) throw Error("Registration inventory changed");
  for (const file of files) {
    const proof = await finalizedCanonicalObject(contentRoot,file.path,sourceRoot);
    if (proof?.id !== file.id || proof.sizeBytes !== file.sizeBytes) throw Error("Registration file changed");
  }
}

export async function inspectRegisteredMembers(
  { client, storage }: Pick<ItemServices, "client" | "storage">,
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
