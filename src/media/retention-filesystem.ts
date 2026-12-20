import { constants, promises as fs, type BigIntStats } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { currentEffects } from "../runtime/execution-effects";
import type { ObservedFile, RetentionDisk, RetentionFilePlan } from "./retention-policy-types";
export type PhysicalFile = Pick<RetentionFilePlan, "device"|"inode"|"sizeBytes"|"allocatedBytes"|"mtimeNs"|"ctimeNs"> & {
  id?: string; canonicalPath: string; linkCount: number; sha256?: string;
};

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
      return matchesRetentionFile(stat,file) ? file.allocatedBytes : null;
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

export const unknownAllocation = {
  physicalId: null, linkCount: null, mtimeNs: null, ctimeNs: null, allocatedBytes: null, verifiedReclaimableBytes: null,
};

export async function observeObject(root: string, file: ObservedFile, sizeBytes: number) {
  const found = await inspectRetentionFile(root,file);
  if (!found) return null;
  const {stat} = found;
  if (!safe(stat.size) || stat.size !== BigInt(sizeBytes) || !safe(stat.nlink) || !safe(stat.blocks * 512n))
    throw Error("Canonical size or allocation changed");
  const physical = {id:file.id, canonicalPath:found.path, device:String(stat.dev), inode:String(stat.ino),
    sizeBytes, allocatedBytes:Number(stat.blocks * 512n), linkCount:Number(stat.nlink),
    mtimeNs:String(stat.mtimeNs), ctimeNs:String(stat.ctimeNs)};
  file.physicalId = physical.device + ":" + physical.inode;
  file.allocatedBytes = physical.allocatedBytes;
  file.linkCount = physical.linkCount;
  file.mtimeNs = physical.mtimeNs;
  file.ctimeNs = physical.ctimeNs;
  return physical;
}

export async function verifiedAllocation(file: PhysicalFile, measure = ext4ReclaimableAllocation) {
  const bytes = await measure({...file});
  return bytes !== null && Number.isSafeInteger(bytes) && bytes >= 0 && bytes <= file.allocatedBytes ? bytes : null;
}

type AuditedObject = Omit<ObservedFile,"ownership"|"references"|"presence"> & {
  ownership: string; references: string; presence: string;
};

// Reopen the observed object before freezing it. Execution verifies it again before moving.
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

export async function freezeRemoval(root:string, files:readonly ObservedFile[], device:string,
  afterFile?: () => void | Promise<void>) {
  const frozen: RetentionFilePlan[] = [];
  for (const file of files) {
    frozen.push(await freezeRetentionFile(root,file,device));
    if (afterFile) await afterFile();
  }
  return frozen;
}

export async function recheckObjects(root:string, files:readonly ObservedFile[], physical:ReadonlyMap<string,PhysicalFile>) {
  for (const file of files) {
    if (file.ownership !== "verified-owned") continue;
    const current = await inspectRetentionFile(root,file);
    const expected = physical.get(file.id);
    if (file.presence === "missing" ? current !== null : !current || !expected ||
        !matchesRetentionFile(current.stat,expected,false,BigInt(expected.linkCount)))
      throw Error("Canonical file changed across observation");
  }
}

export function matchesRetentionFile(stat: BigIntStats, file: RetentionFilePlan | PhysicalFile, moved = false, links = 1n) {
  return stat.isFile() && String(stat.dev) === file.device && String(stat.ino) === file.inode && stat.size === BigInt(file.sizeBytes) &&
    stat.nlink === links && String(stat.mtimeNs) === file.mtimeNs && (moved || String(stat.ctimeNs) === file.ctimeNs) &&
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
