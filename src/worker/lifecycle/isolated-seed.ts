import { createHash } from "node:crypto";
import { lstat, mkdir, realpath } from "node:fs/promises";
import path from "node:path";
import type { Binding, File } from "@podible/engine/values/engine";
import { captureReuseFile, captureReuseRoot, matchesReusePieces, prefillReuseFile } from "../../media/reuse-layout";
import { assertReusePath, type ReuseSourceFile } from "../../media/reuse-plan";
import type { TorrentManifest, TorrentSnapshot, TorrentGuard, SeedClient, TorrentRef } from "../../media/torrent-client";
import type { Providers } from "./providers";

// The reducer specifies every source. Neither a matching filename nor a
// matching length on its own authorizes copying anything from the library.
export async function verifiedSources(contentRoot: string, manifest: TorrentManifest, metainfo: Uint8Array, hash: string,
  existing: readonly Binding[], files: readonly File[], check: () => void) {
  const bindings = new Map(existing.map(binding => [binding.index, binding]));
  if (existing.length !== manifest.length || bindings.size !== existing.length)
    throw Error("Missing or duplicate file binding");
  const root = await captureReuseRoot({ rootPath: contentRoot, markerName: ".podible-content.json" });
  const sources: ReuseSourceFile[] = [];
  for (const [index, member] of manifest.entries()) {
    check();
    const binding = bindings.get(index);
    const file = files.find(f => f.id === binding?.file && f.revision === binding.revision);
    if (!file || file.bytes !== member.size || !member.size) throw Error("Missing or changed prefill source");
    const source = await captureReuseFile({ root, sourceId: file.id, sourcePath: file.pathRef });
    const revision = createHash("sha256").update(JSON.stringify([file.id, source.identity.mtimeNs, file.bytes])).digest("hex");
    if (source.identity.device !== file.device || source.size !== file.bytes || revision !== file.revision)
      throw Error("Prefill source changed");
    assertReusePath(member.path);
    sources.push(source);
  }
  return await matchesReusePieces(sources, metainfo, hash, check) ? sources : null;
}

export async function prefillBoundFiles(directory: string, manifest: TorrentManifest,
  sources: readonly ReuseSourceFile[], check: () => void) {
  const created = new Set<string>();
  for (const [index, member] of manifest.entries()) {
    check();
    let parent = directory;
    for (const segment of member.path.split("/").slice(0, -1)) {
      if (await realpath(parent) !== parent) throw Error("Prefill destination redirected");
      parent = path.join(parent, segment);
      if (!created.has(parent)) {
        await mkdir(parent);
        created.add(parent);
      }
    }
    if (await realpath(parent) !== parent) throw Error("Prefill destination redirected");
    check();
    await prefillReuseFile(sources[index]!, path.join(directory, member.path), check);
  }
  check();
}

// Revalidate the private layout on reconciliation too. A hardlink or
// symlink here would defeat the separation from a published source.
export async function assertPrivateLayout(directory: string, manifest: TorrentManifest) {
  for (const member of manifest) {
    const file = path.join(directory, member.path);
    const stat = await lstat(file);
    if (!stat.isFile() || stat.nlink !== 1 || stat.size !== member.size || await realpath(file) !== file)
      throw Error("Private prefill layout changed");
  }
}

export async function startProtectedSeed(client: Pick<SeedClient, "resumeSeedOnly">, ref: TorrentRef,
  verify: TorrentGuard) {
  if (!client.resumeSeedOnly) throw Error("Missing seed-only control");
  await client.resumeSeedOnly(ref, row => {
    if (row.ref.clientId !== ref.clientId || row.ref.nativeId !== ref.nativeId || row.state !== "inactive" ||
        !row.seedOnly || !row.complete || row.downloadedEver !== 0) throw Error("Seed changed before start");
    verify(row);
  });
}

export async function verifySeed(client: Providers["client"], seen: TorrentSnapshot, size: number,
  manifest: TorrentManifest, initial: boolean, check: () => void, blocked: () => boolean): Promise<TorrentSnapshot | "piece-mismatch" | null> {
  const { ref, location, registrationDigest } = seen;
  function protectedRegistration(row: TorrentSnapshot) {
    return row.ref.clientId === ref.clientId && row.ref.nativeId === ref.nativeId &&
      row.location.rootId === location.rootId && row.location.relativePath === location.relativePath &&
      row.registrationDigest === registrationDigest && row.seedOnly && row.downloadedEver === 0 &&
      row.sizeBytes === size && row.state !== "downloading";
  }
  function issue(row: TorrentSnapshot) {
    if (!protectedRegistration(row)) return "unsafe";
    if (row.state === "inactive" && row.integrityError === "piece-mismatch") return "piece-mismatch";
    if (row.integrityError || (row.errorKind && row.errorKind !== "tracker")) return "unsafe";
  }
  const verified = (row: TorrentSnapshot) =>
    !issue(row) && row.complete && row.verifiedBytes === size && row.uncheckedBytes === 0;
  const problem = issue(seen);
  if (problem) return problem === "piece-mismatch" ? problem : null;
  // A paused add can still be waiting for the initial piece check. Request it
  // at most once per add/reconciliation, then let the normal transfer poll run.
  if (initial && seen.state === "inactive" && !verified(seen)) {
    if (blocked()) return seen;
    if (!client.recheck) return null;
    check();
    await client.recheck(ref);
    seen = await client.inspect(ref, manifest);
    const problem = issue(seen);
    if (problem) return problem === "piece-mismatch" ? problem : null;
  }
  if (seen.state === "checking") return seen;
  // Record a verified, owned rejection in inventory. Missing counters or lost
  // protection cannot establish that authority, even at the expected path.
  if (seen.state === "inactive" && !seen.complete && seen.uncheckedBytes === 0 &&
      seen.verifiedBytes !== undefined && Number.isSafeInteger(seen.verifiedBytes) &&
      seen.verifiedBytes >= 0 && seen.verifiedBytes < size) return "piece-mismatch";
  if (!verified(seen)) return null;
  if (seen.state === "inactive") {
    if (blocked()) return seen;
    if (!client.resumeSeedOnly) return null;
    await startProtectedSeed(client, ref, row => {
      check();
      if (blocked() || !verified(row)) throw Error("Seed changed before start");
    });
    seen = await client.inspect(ref, manifest);
    if (!verified(seen)) return null;
  }
  return seen;
}
