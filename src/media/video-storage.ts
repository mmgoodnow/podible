import type { SettingsStore } from "../db/settings-store";
import { isVideoExtension } from "@podible/video/containers";
import { readMountPin, recoveryContained, recoveryDigest, recoveryDirectory, recoveryIdentity, recoveryStat, type MountRead, type RecoveryMount } from "./recovery-filesystem";
import { managedId, managedPath } from "./storage-paths";
import { observeManagedObject } from "./recovery-filesystem";
import { promises as fs } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { z } from "zod";
import { initializeManagedContent } from "./library-view";

// Preserve the existing on-disk mount binding for both formats.
function key(root: string) {
  return `movie-content-mount:${createHash("sha256").update(path.resolve(root)).digest("hex")}`;
}
export async function assertVideoStorage(repo: MountRead, contentRoot: string) {
  const expected = readMountPin(repo, contentRoot);
  if (!expected)
    throw new Error("Video content storage has not been initialized");
  const marker = path.join(contentRoot, ".podible-content.json");
  const stat = await fs.lstat(marker);
  if (
    !stat.isFile() ||
    stat.isSymbolicLink() ||
    (await fs.realpath(contentRoot)) !== path.resolve(contentRoot)
  )
    throw new Error("Video content mount is not canonical");
  const identity = z
    .object({ id: z.string().uuid() })
    .parse(JSON.parse(await fs.readFile(marker, "utf8"))).id;
  if (identity !== expected)
    throw new Error(
      "Video content mount identity changed; refusing filesystem writes",
    );
}
export async function prepareVideoStorage(
  repo: Pick<SettingsStore, "getJsonState" | "setJsonState">,
  contentRoot: string,
) {
  if (!repo.getJsonState<string>(key(contentRoot))) {
    const id = await initializeManagedContent(contentRoot);
    repo.setJsonState(key(contentRoot), id);
  }
  await assertVideoStorage(repo, contentRoot);
}

// An already published link may predate recorded inspections. Pin the
// observed object on its verified volume, independent of the link inode.
export function videoSourceSeal(mount: RecoveryMount, content: string, sizeBytes: number) {
  if (mount.state!=="verified" || !mount.contentId || !Number.isSafeInteger(sizeBytes) || sizeBytes<=0) return;
  const object = recoveryContained(mount.contentRoot,content);
  if (!recoveryDirectory(path.dirname(object))) return;
  const stat = recoveryStat(object);
  if (!stat?.isFile() || stat.size!==BigInt(sizeBytes)) return;
  return recoveryDigest([mount.contentId,object,recoveryIdentity(stat)]);
}

export function observeVideoFile(mount: RecoveryMount, file: { id: string; relativePath: string; sizeBytes: number }) {
  const unknown = { presence: "unknown" as const, evidence: null as ReturnType<typeof recoveryIdentity> };
  if (mount.state !== "verified") return unknown;
  try {
    if (!Number.isSafeInteger(file.sizeBytes) || file.sizeBytes < 0 ||
        !isVideoExtension(path.extname(file.relativePath)) || !managedId.safeParse(file.id).success ||
        file.relativePath !== managedPath(file.id, path.extname(file.relativePath))) return {...unknown,invalidPath:true};
    if (file.id.length === 64) return observeManagedObject(mount,file,file.id);
    const full = recoveryContained(mount.contentRoot, file.relativePath);
    if (!recoveryDirectory(path.dirname(full))) return { presence: "missing" as const, evidence: null };
    const found = recoveryStat(full);
    if (!found) return { presence: "missing" as const, evidence: null };
    if (!found.isFile() || found.isSymbolicLink() || found.size !== BigInt(file.sizeBytes)) return unknown;
    return { presence: "present" as const, evidence: recoveryIdentity(found) };
  } catch { return unknown; }
}
