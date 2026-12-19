import { randomUUID } from "node:crypto";
import { adoptContentFile } from "./content-store";
import { promises as fs } from "node:fs";
import path from "node:path";
import { z } from "zod";
import { type CanonicalDownload, finalizeCanonicalDownloadFile, readCanonicalDownload, resolveDownloadMembers, resolveDownloadFile } from "./canonical-download";

const count = z.number().int().nonnegative().safe();
export const videoFileIdentity = z.object({ mtimeMs: z.number(), ctimeMs: z.number(), device: count, inode: count });
type FileIdentity = z.infer<typeof videoFileIdentity>;

export class ChangedVideoSource extends Error {}

/** Check the whole mapping, including sidecars, before probing any playable member. */
export async function inspectDownloadMembers(input: {
  sourceRoot: string;
  files: readonly { index: number; path: string }[];
  manifest: readonly { path: string; size: number; identity?: FileIdentity }[];
} & ({managedRoot:string} | {downloads:string; contentRoot:string})) {
  const { sourceRoot, files, manifest } = input;
  const root = "downloads" in input ? input.downloads : path.resolve(input.managedRoot, "downloads");
  if (!sourceRoot.startsWith(root + path.sep) || await fs.realpath(root) !== root || await fs.realpath(sourceRoot) !== sourceRoot)
    throw new Error("Download source layout is not canonical");
  if (!files.length || files.length !== manifest.length || new Set(files.map(file => file.index)).size !== manifest.length)
    throw new Error("Client file manifest changed");
  const contentRoot = "contentRoot" in input ? input.contentRoot : path.join(input.managedRoot, "objects");
  const reservation = await readCanonicalDownload(contentRoot, sourceRoot);
  const resolve = resolveDownloadMembers(contentRoot, sourceRoot, reservation);
  const identities: FileIdentity[] = [];
  for (const file of files) {
    const expected = manifest[file.index];
    if (!Number.isInteger(file.index) || !expected || file.path !== path.resolve(sourceRoot, expected.path) ||
      !path.resolve(file.path).startsWith(sourceRoot + path.sep))
      throw new Error("Client file mapping escaped its layout");
    const resolved = await resolve(file.path, expected.size);
    const stat = await fs.lstat(resolved.path);
    if (!stat.isFile() || stat.size !== expected.size || BigInt(stat.dev) !== resolved.stat.dev || BigInt(stat.ino) !== resolved.stat.ino)
      throw new Error("Completed file changed during verification");
    const current = { mtimeMs: stat.mtimeMs, ctimeMs: stat.ctimeMs, device: stat.dev, inode: stat.ino };
    const prior = expected.identity;
    if (prior && (prior.mtimeMs !== current.mtimeMs || prior.ctimeMs !== current.ctimeMs ||
      prior.device !== current.device || prior.inode !== current.inode))
      throw new ChangedVideoSource("Previously verified video source file changed");
    identities[file.index] = current;
  }
  if (JSON.stringify(await readCanonicalDownload(contentRoot, sourceRoot)) !== JSON.stringify(reservation))
    throw new Error("Download source reservation changed");
  return identities;
}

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
  initial?: Members["files"];
  active(): void;
  assertStorage(): Promise<void>;
  save(): void;
  afterBatch?(phase: "adopt"): Promise<void>;
}, selected: Candidate[], fileIds: Record<string,string>, batch?: boolean) {
  const { downloads, sourceRoot, contentRoot, active } = input;
  active();
  const files = input.initial ?? await input.files();
  const identities = await inspectDownloadMembers({downloads,contentRoot,sourceRoot,files,manifest:input.manifest});
  active();
  const manifest = input.manifest.map((file,i) => ({...file,identity:identities[i]}));
  if (!selected.length || new Set(selected.map(file => file.index)).size !== selected.length ||
      selected.some(file => (!input.initial && !input.manifest[file.index]?.identity) ||
        !manifest[file.index]?.identity || manifest[file.index]?.size !== file.sizeBytes ||
        manifest[file.index]?.path !== file.name))
    throw new Error("Invalid inspected member selection");
  const paths = new Map(files.map(file => [file.index,file.path]));
  const verifiedPath = async (candidate: Candidate) => {
    const file = paths.get(candidate.index)!;
    const resolved = await resolveDownloadFile(contentRoot,sourceRoot,file,candidate.sizeBytes);
    const stat = await fs.lstat(resolved.path), identity = manifest[candidate.index]!.identity!;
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
  active();
  await inspectDownloadMembers({downloads,contentRoot,sourceRoot,files:await input.files(),manifest});
  active();
  return content;
}

export async function adoptReservedMembers(input:{
  contentRoot:string; sourceRoot:string; downloads:string; reservation:CanonicalDownload;
  active():void; files():Promise<Members["files"]>; initial:Members["files"];
}) {
  const {contentRoot,sourceRoot,downloads,reservation,active,files,initial} = input;
  if (!reservation.ready || !reservation.sealed || reservation.contentRoot !== contentRoot ||
      reservation.sourceRoot !== sourceRoot) throw Error("Unverified sealed registration");
  // A sibling may have been sealing since this member surrendered its writer.
  const expected = JSON.stringify(reservation);
  const assertStorage = async () => {
    if (JSON.stringify(await readCanonicalDownload(contentRoot,sourceRoot)) !== expected)
      throw Error("Download reservation changed");
    active();
  };
  await assertStorage();
  const manifest = reservation.files;
  const selected = reservation.files.flatMap((file, index) => file.relativePath
    ? [{ index, name: file.path, sizeBytes: file.size }] : []);
  if (!selected.length) {
    await inspectDownloadMembers({contentRoot,downloads,sourceRoot,files:initial,manifest});
    return [];
  }
  const ids = Object.fromEntries(selected.map(({ index }) => [index, reservation.files[index]!.id]));
  const stored = await inspectAndAdoptMembers({
    manifest, contentRoot, downloads, sourceRoot, files, active, initial,
    save() { throw new Error("Missing reserved file identity"); },
    assertStorage,
  }, selected, ids, true);
  await assertStorage();
  return stored.map(({ id, relativePath, sizeBytes }, i) => {
    if (id !== ids[selected[i]!.index]) throw new Error("Registration file changed");
    return Object.freeze({ id, path:path.join(contentRoot,relativePath), sizeBytes });
  });
}
