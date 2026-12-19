import path from "node:path";
import { lstat } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { finalizedCanonicalObject, finalizeCanonicalDownloadFile, readCanonicalDownload, resolveDownloadFile } from "../media/canonical-download";
import type { SealedSource } from "../media/download-observation";
import { downloadComplete } from "../media/download-lifecycle";
import { adoptContentFile } from "../media/content-store";
import { inspectDownloadMembers } from "../media/download-members";
import type { FileRecord, ItemServices, Selection } from "../media/item-family";
import { downloadLocation, observedRegistration, sameFiles } from "../media/transfer-controls";
import { downloadDirectory } from "../media/transfer-manager";

type Members = Parameters<typeof inspectDownloadMembers>[0];
type Candidate = { index: number; name: string; sizeBytes: number };
type Stored = Awaited<ReturnType<typeof adoptContentFile>>;

// Offsets are part of the durable adoption keys.
export const batchSize = 4;
// Keep input order and never release the writer while a sibling is in flight.
export async function memberBatch<T, R>(members: T[], offset: number, process: (member: T) => Promise<R>) {
  const settled = await Promise.allSettled(members.slice(offset, offset + batchSize).map(process));
  return settled.map(result => { if (result.status === "rejected") throw result.reason; return result.value; });
}

export async function inspectAndAdoptMembers(input: Omit<Members,"files"> & {
  contentRoot: string;
  downloads: string;
  files(): Promise<Members["files"]>;
  active(): void;
  assertStorage(): Promise<void>;
  save(): void;
  afterBatch?(phase: "adopt"): Promise<void>;
}, selected: Candidate[], fileIds: Record<string,string>, batch?: boolean) {
  const { manifest, downloads, sourceRoot, contentRoot, active } = input;
  if (!selected.length || new Set(selected.map(file => file.index)).size !== selected.length ||
      selected.some(file => !manifest[file.index]?.identity || manifest[file.index]?.size !== file.sizeBytes ||
        manifest[file.index]?.path !== file.name))
    throw new Error("Invalid inspected member selection");
  const verify = async () => {
    active();
    const files = await input.files();
    await inspectDownloadMembers({downloads,contentRoot,sourceRoot,files,manifest});
    active();
    return files;
  };
  const paths = new Map((await verify()).map(file => [file.index,file.path]));
  const verifiedPath = async (candidate: Candidate) => {
    const file = paths.get(candidate.index)!;
    const resolved = await resolveDownloadFile(contentRoot,sourceRoot,file,candidate.sizeBytes);
    const stat = await lstat(resolved.path), identity = manifest[candidate.index]!.identity!;
    if (stat.dev !== identity.device || stat.ino !== identity.inode || stat.size !== candidate.sizeBytes ||
        stat.mtimeMs !== identity.mtimeMs || stat.ctimeMs !== identity.ctimeMs)
      throw new Error("Selected download file changed after verification");
    return file;
  };
  async function sealedSelection() {
    const reservation = await readCanonicalDownload(contentRoot,sourceRoot);
    if (!reservation?.sealed) return false;
    const objects = new Set(reservation.files.filter(file => file.relativePath).map(file => file.path));
    return selected.every(file => objects.has(manifest[file.index]!.path));
  }
  const content: Stored[] = [];
  if (batch && selected.length > 1 && await sealedSelection()) {
    for (let offset = 0; offset < selected.length; offset += batchSize) {
      active();
      await input.assertStorage();
      const group = await memberBatch(selected, offset, async candidate => {
        active();
        const file = await verifiedPath(candidate);
        const stored = await finalizeCanonicalDownloadFile(contentRoot,sourceRoot,file,candidate.sizeBytes,active);
        if (!stored) throw new Error("Sealed canonical reservation disappeared");
        return stored;
      });
      content.push(...group);
      await input.afterBatch?.("adopt");
    }
  } else for (const candidate of selected) {
    const {index} = candidate;
    active();
    const fileId = fileIds[index] ?? randomUUID();
    if (!fileIds[index]) {
      fileIds[index] = fileId;
      input.save();
    }
    await input.assertStorage();
    const stored = await adoptContentFile({contentRoot,sourceRoot,sourcePath:await verifiedPath(candidate),
      fileId,expectedSize:candidate.sizeBytes,assertActive:active});
    content.push(stored);
  }
  await verify();
  return content;
}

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
  // A sibling may have been sealing since this member surrendered its writer.
  const expected = JSON.stringify(reservation);
  const assertStorage = async () => {
    if (JSON.stringify(await readCanonicalDownload(contentRoot,sourceRoot)) !== expected)
      throw Error("Download reservation changed");
    active();
  };
  await assertStorage();
  const identities = await inspectDownloadMembers({ contentRoot, downloads, sourceRoot,
    files: await files(), manifest: reservation.files });
  const manifest = reservation.files.map((file, i) => ({ ...file, identity: identities[i] }));
  const selected = reservation.files.flatMap((file, index) => file.relativePath
    ? [{ index, name: file.path, sizeBytes: file.size }] : []);
  const ids = Object.fromEntries(selected.map(({ index }) => [index, reservation.files[index]!.id]));
  const stored = await inspectAndAdoptMembers({
    manifest, contentRoot, downloads, sourceRoot, files, active,
    save() { throw new Error("Missing reserved file identity"); },
    assertStorage,
  }, selected, ids, true);
  await assertStorage();
  return stored.map(({ id, relativePath, sizeBytes }, i) => {
    if (id !== ids[selected[i]!.index]) throw new Error("Registration file changed");
    return Object.freeze({ id, path:path.join(contentRoot,relativePath), sizeBytes });
  });
}
