import { linkSync, lstatSync, realpathSync, renameSync, unlinkSync, type BigIntStats } from "node:fs";
import path from "node:path";
import type { EvictionStorage } from "@podible/engine/eviction";
import { inspectRetentionFile, matchesRetentionFile, ext4ReclaimableAllocation } from "./retention-filesystem";
import type { RetentionFilePlan as File } from "./retention-policy-types";
import { assertStagingOwner, stagingDirectory, syncDirectory } from "./retention-staging";
import { recoveryDirectory, recoveryJson } from "./recovery-filesystem";
import { closeSync, fsyncSync, openSync, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";

type Digest = (path: string) => Promise<string>;

// Called only inside the restore transaction after assertRestored has
// rechecked the digest-proven inode. Link/unlink changes ctime, not content.
export function refreshFinalization(root:string,owner:string,file:File) {
  const canonical = path.join(root,file.relativePath);
  const name = canonical+".podible-finalized.json";
  const proof = recoveryJson(name) as Record<string,unknown>|null;
  const ctimeNs = String(lstatSync(canonical,{bigint:true}).ctimeNs);
  if (proof?.version!==2 || proof.contentOwner!==owner || proof.id!==file.id ||
      proof.relativePath!==file.relativePath || proof.device!==file.device || proof.inode!==file.inode ||
      proof.sizeBytes!==file.sizeBytes || proof.mtimeNs!==file.mtimeNs ||
      (proof.ctimeNs!==file.ctimeNs && proof.ctimeNs!==ctimeNs)) throw Error("Finalization identity changed");
  if (proof.ctimeNs===ctimeNs) return;
  const temporary = name+"."+randomUUID();
  const fd = openSync(temporary,"wx",0o600);
  try { writeFileSync(fd,JSON.stringify({...proof,ctimeNs})); fsyncSync(fd); } finally { closeSync(fd); }
  renameSync(temporary,name);
  const directory = openSync(path.dirname(name),"r");
  try { fsyncSync(directory); } finally { closeSync(directory); }
}
type Found = { path: string; stat: BigIntStats };
type Directory = Parameters<typeof stagingDirectory>[1];
type Options = {
  root: string;
  directory: Directory;
  contentId: string;
  id: string;
  proofs: ReadonlyMap<string, string>;
  digest: Digest;
  reclaimableAllocation?: typeof ext4ReclaimableAllocation;
  afterCheckpoint?: (name: string) => void | Promise<void>;
  removeFence(effect: () => void): void;
  restoreFence(revision: number, effect: () => void): void;
};

// A digest is only valid for the descriptor read. Recheck the pathname
// after the read, then carry the change time to the synchronous mutation.
export async function originalProof(root: string, file: File, digest: Digest) {
  const source = await inspectRetentionFile(root, file);
  if (!source || !matchesRetentionFile(source.stat, file)) throw new Error("Canonical retention identity changed before proof");
  const sha256 = await digest(source.path);
  const after = await inspectRetentionFile(root, file);
  if (!after || !matchesRetentionFile(after.stat, file)) throw new Error("Canonical retention identity changed during proof");
  return sha256;
}

function matches(stat: BigIntStats, file: File, links: 1n | 2n) {
  return stat.isFile() && stat.nlink === links &&
    matchesRetentionFile(links === 1n ? stat : { ...stat, nlink: 1n }, file, true);
}

function assertCurrent(name: string, file: File, ctime: bigint, links: 1n | 2n) {
  const current = lstatSync(name, { bigint: true });
  if (realpathSync(name) !== name || !matches(current, file, links) || current.ctimeNs !== ctime)
    throw new Error("Retention object changed at mutation fence");
}

function absent(name: string) {
  if (!recoveryDirectory(path.dirname(name))) return;
  try { lstatSync(name); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return; throw error; }
  throw new Error("Retention destination already exists");
}

export function evictionFiles(options: Options) {
  const { root, directory, contentId, proofs, digest, afterCheckpoint } = options;
  const staging = path.join(root, directory);
  const staged = (file: File) => ({ relativePath: directory + "/" + options.id + "-" + file.id + path.extname(file.relativePath) });
  const owned = () => assertStagingOwner(staging, contentId);
  const prove = async (entry: Found, file: File, links: 1n | 2n) => {
    if (!matches(entry.stat, file, links) || await digest(entry.path) !== proofs.get(file.id))
      throw new Error("Retention object differs from durable proof");
    assertCurrent(entry.path, file, entry.stat.ctimeNs, links);
  };
  const restored = new Map<File, bigint | null>();
  const storage: EvictionStorage<File, bigint> = {
    async prepare() {
      await stagingDirectory(root, directory, contentId, options);
    },
    async location(file) {
      owned();
      const source = await inspectRetentionFile(root, file);
      const moved = await inspectRetentionFile(root, staged(file));
      if (source && moved) throw new Error("Both canonical and staged retention objects exist");
      if (source && !matchesRetentionFile(source.stat, file)) throw new Error("Canonical retention identity changed");
      if (moved && !matchesRetentionFile(moved.stat, file, true)) throw new Error("Staged retention identity changed");
      return source ? "original" : moved ? "staged" : "absent";
    },
    async stage(file) {
      const source = path.join(root, file.relativePath), destination = path.join(root, staged(file).relativePath);
      options.removeFence(() => {
        owned();
        assertCurrent(source, file, BigInt(file.ctimeNs), 1n);
        absent(destination);
        renameSync(source, destination);
      });
      await syncDirectory(path.dirname(source));
      await syncDirectory(staging);
      await afterCheckpoint?.("file-staged");
    },
    async verifyStaged(file) {
      owned();
      const moved = await inspectRetentionFile(root, staged(file));
      if (!moved) throw new Error("Missing staged retention object");
      await prove(moved, file, 1n);
      const stat = moved.stat;
      const allocation = await (options.reclaimableAllocation ?? ext4ReclaimableAllocation)({
        ...file, canonicalPath: moved.path, linkCount: 1, ctimeNs: String(stat.ctimeNs),
      });
      if (allocation === null || !Number.isSafeInteger(allocation) ||
          allocation < file.reclaimableBytes || allocation > file.allocatedBytes)
        throw new Error("Filesystem reclaimability changed before deletion");
      return stat.ctimeNs;
    },
    async remove(file, ctime) {
      const name = path.join(root, staged(file).relativePath);
      options.removeFence(() => {
        owned();
        absent(path.join(root, file.relativePath));
        assertCurrent(name, file, ctime, 1n);
        unlinkSync(name);
      });
      await syncDirectory(staging);
      await afterCheckpoint?.("file-unlinked");
    },
    async restore(file, revision) {
      let canonical = await inspectRetentionFile(root, file);
      const moved = await inspectRetentionFile(root, staged(file));
      if (moved) {
        owned();
        const name = path.join(root, file.relativePath);
        // link is exclusive. If interrupted between link and unlink, both
        // names must still refer to exactly the planned two-link inode.
        if (!canonical) {
          await prove(moved, file, 1n);
          options.restoreFence(revision,() => {
            owned();
            if (realpathSync(path.dirname(name)) !== path.dirname(name)) throw new Error("Recovery directory changed");
            assertCurrent(moved.path, file, moved.stat.ctimeNs, 1n);
            linkSync(moved.path, name);
          });
          await syncDirectory(path.dirname(name));
          await afterCheckpoint?.("file-restored-linked");
        }
        const latest = await inspectRetentionFile(root, staged(file));
        if (!latest) throw new Error("Staged object lost during restoration");
        await prove(latest, file, 2n);
        options.restoreFence(revision,() => {
          owned();
          assertCurrent(name, file, latest.stat.ctimeNs, 2n);
          assertCurrent(latest.path, file, latest.stat.ctimeNs, 2n);
          unlinkSync(latest.path);
        });
        await syncDirectory(staging);
        canonical = await inspectRetentionFile(root, file);
        if (!canonical) throw new Error("Lost restored canonical object");
      }
      if (!canonical) {
        restored.set(file, null);
        return "absent";
      }
      await prove(canonical, file, 1n);
      restored.set(file, canonical.stat.ctimeNs);
      return "present";
    },
  };
  return {
    ...storage,
    assertAbsent(files: readonly File[]) {
      owned();
      for (const file of files) {
        absent(path.join(root, file.relativePath));
        absent(path.join(root, staged(file).relativePath));
      }
    },
    // Committing the selection and repairing the view are separate effects.
    // A retry between them cannot trust the saved list of present files alone.
    async verifyRestored(file: File) {
      const entry = await inspectRetentionFile(root, file);
      if (!entry) throw new Error("Restored file is missing");
      await prove(entry, file, 1n);
      restored.set(file, entry.stat.ctimeNs);
    },
    assertRestored() {
      const present = new Set<string>();
      for (const [file, ctime] of restored) {
        const name = path.join(root, file.relativePath);
        absent(path.join(root, staged(file).relativePath));
        if (ctime === null) absent(name);
        else {
          assertCurrent(name, file, ctime, 1n);
          present.add(name);
        }
      }
      return present;
    },
  };
}
