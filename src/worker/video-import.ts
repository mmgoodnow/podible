import path from "node:path";
import { lstat } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { playableVideoMember } from "@podible/video/containers";
import type { VideoProbe } from "@podible/video/probe";
import { finalizeCanonicalDownloadFile, readCanonicalDownload, resolveDownloadFile } from "../media/canonical-download";
import { adoptContentFile } from "../media/content-store";
import { assertVideoStorage } from "../media/video-storage";
import { inspectDownloadMembers } from "../media/download-members";
import { durableStep, type WorkerContext } from "./context";

type Members = Parameters<typeof inspectDownloadMembers>[0];
type Candidate = { index: number; name: string; sizeBytes: number; probe: VideoProbe };
type Run = { ctx: WorkerContext; prefix: string; active(): void; manifest: Members["manifest"] };

export async function probeVideoMembers(input: Run & {
  files: Members["files"];
  skip?: number[];
  probe(file: string): Promise<VideoProbe>;
  probes: Record<string, VideoProbe | null>;
  checkpoint(): Promise<void>;
}) {
  const { ctx, prefix, active, probes, manifest } = input;
  const candidates = input.files.filter(file => !input.skip?.includes(file.index) && playableVideoMember(path.extname(file.path)));
  const files: Candidate[] = [];
  async function probeCandidate(file: Members["files"][number]) {
    active();
    const probe = await durableStep(ctx, `${prefix}:probe:${file.index}`, async () => {
      if (Object.hasOwn(probes, file.index)) return probes[file.index];
      try { return await input.probe(file.path); } catch { return null; }
    });
    probes[file.index] = probe ?? null;
    const expected = manifest[file.index]!;
    return probe ? { index: file.index, name: expected.path, sizeBytes: expected.size, probe } : null;
  }
  for (let i = 0; i < candidates.length; i += 4) {
    // Never release the writer while another member is still in flight.
    const batch = await Promise.allSettled(candidates.slice(i,i+4).map(probeCandidate));
    for (const result of batch) {
      if (result.status === "rejected") throw result.reason;
      if (result.value) files.push(result.value);
    }
    active();
    await input.checkpoint();
  }
  return { files, incompleteProbe: files.length !== candidates.length };
}

export async function adoptVideoMembers(input: Run & {
  managedRoot: string;
  contentRoot: string;
  sourceRoot: string;
  read(): Promise<Members["files"]>;
  selected: Candidate[];
  batched?: boolean;
  fileIds: Record<string,string>;
  checkpoint?(): void;
  afterBatch?(): Promise<void>;
}) {
  const { ctx, prefix, active, manifest, managedRoot, contentRoot, sourceRoot, selected, fileIds } = input;
  if (!selected.length || new Set(selected.map(file => file.index)).size !== selected.length ||
      selected.some(file => !manifest[file.index]?.identity || manifest[file.index]?.size !== file.sizeBytes))
    throw new Error("Invalid inspected video selection");
  const verify = async () => {
    active();
    const files = await input.read();
    await inspectDownloadMembers({managedRoot,sourceRoot,files,manifest});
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
      throw new Error("Selected video file changed after verification");
    return file;
  };
  const batched = input.batched && selected.length > 1 && await durableStep(ctx, `${prefix}:adoption-mode`, async () => {
    const reservation = await readCanonicalDownload(contentRoot,sourceRoot);
    if (!reservation?.sealed) return false;
    const objects = new Set(reservation.files.filter(file => file.relativePath).map(file => file.path));
    return selected.every(file => objects.has(manifest[file.index]!.path));
  });
  type Stored = Awaited<ReturnType<typeof adoptContentFile>>;
  const content: (Stored & {probe: VideoProbe})[] = [];
  if (batched) {
    for (let offset = 0; offset < selected.length; offset += 4) {
      const group = await durableStep(ctx, `${prefix}:adopt-group:${offset}`, async () => {
        active();
        await assertVideoStorage(ctx.repo, contentRoot);
        const settled = await Promise.allSettled(selected.slice(offset,offset+4).map(async candidate => {
          active();
          const file = await verifiedPath(candidate);
          const stored = await finalizeCanonicalDownloadFile(contentRoot,sourceRoot,file,candidate.sizeBytes,active);
          if (!stored) throw new Error("Sealed canonical reservation disappeared");
          return { ...stored, probe: candidate.probe };
        }));
        return settled.map(result => { if (result.status === "rejected") throw result.reason; return result.value; });
      });
      content.push(...group);
      await input.afterBatch?.();
    }
  } else for (const candidate of selected) {
    const {index} = candidate;
    const fileId = fileIds[index] ?? await durableStep(ctx, `${prefix}:file-id:${index}`, randomUUID);
    if (!fileIds[index]) {
      fileIds[index] = fileId;
      input.checkpoint?.();
    }
    const stored = await durableStep(ctx, `${prefix}:adopt:${index}`, async () => {
      active();
      await assertVideoStorage(ctx.repo,contentRoot);
      return adoptContentFile({contentRoot,sourceRoot,sourcePath:await verifiedPath(candidate),
        fileId,expectedSize:candidate.sizeBytes,assertActive:active});
    });
    content.push({ ...stored, probe: candidate.probe });
  }
  await verify();
  return content;
}
