import { constants, promises as fs, type BigIntStats } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { currentEffects } from "../runtime/execution-effects";
import type { RetentionDisk, RetentionFilePlan } from "./retention-policy-types";
import type { PhysicalFile } from "./retention-service";

const EXT4 = 0xef53n;
const safe = (value: bigint) => value >= 0n && value <= BigInt(Number.MAX_SAFE_INTEGER);

export async function observeRetentionDisk(root: string): Promise<RetentionDisk> {
  const observedAt = new Date().toISOString();
  try {
    if (!path.isAbsolute(root) || await fs.realpath(root) !== root) throw new Error("Noncanonical mount");
    const stat = await fs.lstat(root, { bigint: true }), disk = await fs.statfs(root, { bigint: true });
    const total = disk.blocks * disk.bsize, available = disk.bavail * disk.bsize;
    if (!stat.isDirectory() || !safe(total) || !safe(available) || total <= 0n || available > total) throw new Error("Invalid filesystem counters");
    return { state: "known", filesystem: `0x${disk.type.toString(16)}`, device: String(stat.dev), totalBytes: Number(total),
      availableBytes: Number(available), observedAt, reason: "Observed filesystem available blocks; not physical storage-pool savings." };
  } catch {
    return { state: "unknown", filesystem: null, device: null, totalBytes: null, availableBytes: null, observedAt,
      reason: "Content filesystem is unavailable or its counters are unknown." };
  }
}

/** ext4 has no in-filesystem reflink/snapshot sharing. External pool savings are never inferred. */
export async function ext4ReclaimableAllocation(file: PhysicalFile): Promise<number | null> {
  if (process.platform !== "linux") return null;
  try {
    const disk = await fs.statfs(file.canonicalPath, { bigint: true });
    if (disk.type !== EXT4 || file.linkCount !== 1) return null;
    const handle = await fs.open(file.canonicalPath, constants.O_RDONLY | constants.O_NOFOLLOW);
    try {
      const stat = await handle.stat({ bigint: true });
      if (!stat.isFile() || String(stat.dev) !== file.device || String(stat.ino) !== file.inode || stat.nlink !== 1n ||
          stat.size !== BigInt(file.sizeBytes) || String(stat.ctimeNs) !== file.ctimeNs || stat.blocks * 512n !== BigInt(file.allocatedBytes)) return null;
      return file.allocatedBytes;
    } finally { await handle.close(); }
  } catch { return null; }
}

export async function inspectRetentionFile(root: string, file: Pick<RetentionFilePlan, "relativePath">) {
  const relative = file.relativePath;
  if (path.isAbsolute(relative) || /[\\\x00-\x1f]/.test(relative) || relative.split("/").some((part) => !part || part === "." || part === ".."))
    throw new Error("Unsafe retention path");
  let current = root;
  let observed: BigIntStats | undefined;
  const parts = relative.split("/");
  for (const [index, part] of parts.entries()) {
    current = path.join(current, part);
    let stat;
    try { stat = await fs.lstat(current, { bigint: true }); }
    catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return null; throw error; }
    if (stat.isSymbolicLink() || (index < parts.length - 1 ? !stat.isDirectory() : !stat.isFile()))
      throw new Error("Retention path is not a canonical regular file");
    observed = stat;
  }
  const handle = await fs.open(current, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = await handle.stat({ bigint: true });
    if (await fs.realpath(current) !== current || !observed || !sameRetentionDigestFile(observed, stat)) throw new Error("Retention object changed during inspection");
    return { path: current, stat };
  } finally { await handle.close(); }
}

type AuditedObject = {
  id: string; relativePath: string; physicalId: string | null;
  presence: string; ownership: string; references: string; linkCount: number | null;
  mtimeNs: string | null; ctimeNs: string | null;
  allocatedBytes: number | null; verifiedReclaimableBytes: number | null;
};

// A preview is not an eviction permit. Freeze the same physical proof for a
// movie or each file in a TV season; execution verifies it again before moving.
export async function freezeRetentionFile(root: string, file: AuditedObject, device: string): Promise<RetentionFilePlan> {
  const found = await inspectRetentionFile(root, file);
  const { allocatedBytes, verifiedReclaimableBytes: reclaimableBytes, mtimeNs, ctimeNs } = file;
  if (!found || file.presence !== "present" || file.ownership !== "verified-owned" ||
      file.references !== "verified-unshared" || file.linkCount !== 1 ||
      file.physicalId !== `${device}:${found.stat.ino}` || !safe(found.stat.size) ||
      !mtimeNs || !ctimeNs || allocatedBytes === null || !Number.isSafeInteger(allocatedBytes) ||
      reclaimableBytes === null || !Number.isSafeInteger(reclaimableBytes) ||
      reclaimableBytes < 0 || reclaimableBytes > allocatedBytes)
    throw new Error("Unverified or shared retention object");
  const plan = { id: file.id, relativePath: file.relativePath, sizeBytes: Number(found.stat.size),
    device, inode: String(found.stat.ino), mtimeNs, ctimeNs, allocatedBytes, reclaimableBytes };
  if (!matchesRetentionFile(found.stat, plan)) throw new Error("Retention object changed after preview");
  return plan;
}

export function matchesRetentionFile(stat: BigIntStats, file: RetentionFilePlan, moved = false) {
  return String(stat.dev) === file.device && String(stat.ino) === file.inode && stat.size === BigInt(file.sizeBytes) &&
    stat.nlink === 1n && String(stat.mtimeNs) === file.mtimeNs && (moved || String(stat.ctimeNs) === file.ctimeNs) &&
    stat.blocks * 512n === BigInt(file.allocatedBytes);
}

export type RetentionHashBudget = {
  remainingBytes: number;
  deadline: number;
  onBytesRead?: (file: string, bytes: number) => void;
};

export function sameRetentionDigestFile(before: BigIntStats, after: BigIntStats) {
  return before.isFile() && after.isFile() && before.dev === after.dev && before.ino === after.ino &&
    before.size === after.size && before.mtimeNs === after.mtimeNs && before.ctimeNs === after.ctimeNs &&
    before.nlink === after.nlink;
}

/** Read the entire regular file, without following a replacement symlink or blocking on a FIFO. */
export async function retentionDigest(file: string, budget?: RetentionHashBudget) {
  const effects = currentEffects();
  function check(remaining = 0n) {
    effects?.check();
    if (!budget) return;
    if (!(performance.now() < budget.deadline)) throw new Error("Retention proof deadline exhausted");
    if (!Number.isSafeInteger(budget.remainingBytes) || remaining > BigInt(budget.remainingBytes))
      throw new Error("Retention byte-proof budget exhausted");
  }
  check();
  const hash = createHash("sha256");
  const handle = await fs.open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const before = await handle.stat({ bigint: true });
    if (!before.isFile()) throw new Error("Retention object is not a regular file");
    let remaining = before.size;
    const buffer = Buffer.alloc(1024 * 1024);
    while (remaining > 0n) {
      check(remaining);
      const { bytesRead } = await handle.read(buffer, 0, Math.min(buffer.length, Number(remaining)));
      if (!bytesRead) throw new Error("Retention object changed during byte verification");
      remaining -= BigInt(bytesRead);
      if (budget) {
        budget.remainingBytes -= bytesRead;
        budget.onBytesRead?.(file, bytesRead);
      }
      hash.update(buffer.subarray(0, bytesRead));
    }
    const after = await handle.stat({ bigint: true });
    if (!sameRetentionDigestFile(before, after) || !sameRetentionDigestFile(before, await fs.lstat(file, { bigint: true })))
      throw new Error("Retention object changed during byte verification");
  } finally { await handle.close(); }
  check();
  return hash.digest("hex");
}
