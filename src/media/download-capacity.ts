import { promises as fs } from "node:fs";
import { torrentFileRole } from "./content-file-role";

const headroom = 64n * 1024n ** 2n;

export class StoragePressure extends Error {}
export function storagePressure(error:unknown) {
  return error instanceof StoragePressure || (error instanceof Error && "code" in error &&
    (error.code === "ENOSPC" || error.code === "EDQUOT"));
}

// Exact free bytes are a point-in-time observation, not a durable verdict.
export const capacityStop = "Not enough free disk space for the available releases. Free up space and try again.";

/** Check actual target volumes before starting a new download. Does not reserve space. */
export async function downloadCapacityProblem(input: {
  sourceRoot: string; contentRoot: string; canonical: boolean;
  files: readonly { path: string; size: number }[];
}, read: (root:string) => Promise<{device:bigint;available:bigint;capacity:bigint}> = async root => {
  const [stat, space] = await Promise.all([fs.stat(root, { bigint: true }), fs.statfs(root, { bigint: true })]);
  return { device: stat.dev, available: space.bavail * space.bsize, capacity:space.blocks * space.bsize };
}): Promise<string | null> {
  let canonicalBytes = 0n, downloadBytes = 0n;
  for (const file of input.files) {
    if (input.canonical && torrentFileRole(file.path) === "content") canonicalBytes += BigInt(file.size);
    else downloadBytes += BigInt(file.size);
  }
  const volumes = new Map<bigint, { required: bigint; available: bigint; capacity:bigint }>();
  for (const [root, bytes] of [[input.contentRoot, canonicalBytes], [input.sourceRoot, downloadBytes]] as const) {
    if (bytes === 0n) continue;
    const { device, available, capacity } = await read(root);
    const prior = volumes.get(device);
    volumes.set(device, { required: (prior?.required ?? 0n) + bytes, capacity,
      available: prior && prior.available < available ? prior.available : available });
  }
  // Only reject a release that could not fit even on an empty volume.
  for (const { required, capacity } of volumes.values())
    if (capacity < required + headroom)
      return `Not enough free disk space for this release: ${required + headroom} bytes needed including headroom, ${capacity} total`;
  for (const { required, available } of volumes.values())
    if (available < required + headroom) throw new StoragePressure("Waiting for free disk space");
  return null;
}
