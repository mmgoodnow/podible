import { promises as fs } from "node:fs";
import path from "node:path";
import type { WorkerContext } from "../worker/context";
import { assertWorkerActive } from "../worker/context";
import { assertDownloadIdentity } from "./download-lifecycle";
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
  const watch = ctx.transferWait?.recovery(input.prefix,ref,claim.location);
  if (!watch) throw new Error("Source recovery requires a transfer subscription");
  let deadline = watch.state;
  if (deadline === "confirmed") return;
  if (deadline === undefined) {
    if (!await missingSource(sourceRoot,metadata)) return;
    deadline = Date.now()+10_000;
    assertWorkerActive(ctx);
    watch.save(deadline);
    await recheckDownload(client,claim);
  }
  // Transmission can still report the previous completion after accepting
  // verification. Wait for fresh evidence without sending another check.
  active();
  const seen = await client.inspect(ref);
  active();
  assertDownloadIdentity(seen,ref,claim.location);
  if (seen.seedOnly) throw new Error("Recovery cannot repair a seed-only transfer");
  if (seen.state === "checking" || !seen.complete) return watch.save("confirmed");
  const remaining = deadline-Date.now();
  if (remaining <= 0) throw new Error("Recovery recheck did not establish a fresh incomplete/checking state");
  return watch.park(Math.min(remaining,500));
}

async function missingSource(sourceRoot:string, metadata:ReturnType<typeof inspectMetainfo>) {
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
  return absent;
}
