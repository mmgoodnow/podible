import { promises as fs } from "node:fs";
import path from "node:path";
import type { WorkerContext } from "../worker/context";
import { assertWorkerActive } from "../worker/context";
import type { TorrentClient } from "./torrent-client";
import { recheckDownload, type DownloadClaim } from "./transfer-controls";
import type { inspectMetainfo } from "./metainfo";

/** Recheck only an explicitly retried successful source with genuinely absent bytes, never every existing torrent. */
export async function recoverMissingTorrentSource(input: {
  ctx: WorkerContext; client: TorrentClient; claim: DownloadClaim; sourceRoot: string;
  metadata: ReturnType<typeof inspectMetainfo>; prefix: string;
}) {
  const { ctx, client, claim, metadata, sourceRoot } = input;
  const { ref, assertActive: active } = claim;
  assertWorkerActive(ctx);
  active();
  if (await fs.realpath(sourceRoot) !== sourceRoot) throw new Error("Recovery source root is not canonical");
  let absent = false;
  for (const file of metadata.files) {
    const full = path.resolve(sourceRoot, file.path);
    if (!full.startsWith(sourceRoot + path.sep)) throw new Error("Recovery source escapes its metainfo root");
    let parent = sourceRoot, missingParent = false;
    for (const part of path.relative(sourceRoot, path.dirname(full)).split(path.sep).filter(Boolean)) {
      parent = path.join(parent, part);
      try {
        const stat = await fs.lstat(parent);
        if (!stat.isDirectory() || stat.isSymbolicLink()) throw new Error("Recovery source has a noncanonical ancestor");
      } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; missingParent = true; break; }
    }
    if (missingParent) { absent = true; continue; }
    try {
      const stat = await fs.lstat(full);
      if (!stat.isFile() || stat.isSymbolicLink() || stat.size !== file.size || await fs.realpath(full) !== full)
        throw new Error("Existing recovery source changed; absence is not established");
    } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; absent = true; }
  }
  if (!absent) return;
  assertWorkerActive(ctx);
  await recheckDownload(client, claim);
  // A verify RPC acknowledgement is not evidence that the daemon has stopped
  // serving its old completion state. Require a check/incomplete observation.
  for (let poll = 0; poll < 100; poll++) {
    assertWorkerActive(ctx);
    active(); const observed = await client.inspect(ref); active();
    if (observed.ref.clientId !== ref.clientId || observed.ref.nativeId !== ref.nativeId)
      throw new Error("Recovery recheck changed torrent identity");
    assertWorkerActive(ctx);
    if (observed.state === "checking" || !observed.complete) return;
    if (poll < 99) await Bun.sleep(100);
  }
  throw new Error("Recovery recheck did not establish a fresh incomplete/checking state");
}
