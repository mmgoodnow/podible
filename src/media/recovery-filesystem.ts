import { publicationView } from "./file-views";
import { readManagedObject } from "./managed-object";
import type { SettingsStore } from "../db/settings-store";
import {
  adoptedFilePath, adoptedRecordName, adoptedRecordSchema, finalizationPath, finalizedSchema, matchesIdentity, objectPath,
} from "./storage-paths";
import { createHash, randomUUID } from "node:crypto";
import {
  constants, closeSync, fstatSync, fsyncSync, lstatSync, mkdirSync,
  openSync, opendirSync, readFileSync, readlinkSync, realpathSync, renameSync, writeFileSync,
  type BigIntStats,
} from "node:fs";
import path from "node:path";
import { z } from "zod";
import type { LibraryViewEntry } from "./library-view";
import type { RecoveryResource } from "./recovery-types";

export function recoveryDigest(value: unknown): string {
  return createHash("sha256").update(JSON.stringify(value)).digest("hex");
}
export function recoveryContained(root: string, relative: string): string {
  if (!relative || path.isAbsolute(relative) || /[\\\x00-\x1f\x7f]/.test(relative) ||
      relative.split("/").some((part) => !part || part === "." || part === ".." || part.startsWith(".podible")))
    throw new Error("Unsafe recovery path");
  const result = path.resolve(root, relative);
  if (!result.startsWith(root + path.sep)) throw new Error("Recovery path escaped root");
  return result;
}
export function recoveryStat(file: string): BigIntStats | null {
  try { return lstatSync(file, { bigint: true }); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return null; throw error; }
}
export function recoveryIdentity(file: BigIntStats | null) {
  return file ? [file.dev, file.ino, file.size, file.mtimeNs, file.ctimeNs, file.mode].map(String) : null;
}
/** Walk from /, not just the last parent: existing ancestors must never be symlinks. */
export function recoveryDirectory(root: string, create = false): boolean {
  if (!path.isAbsolute(root) || path.resolve(root) !== root) throw new Error("Noncanonical recovery root");
  let current = path.parse(root).root;
  for (const part of root.split(path.sep).filter(Boolean)) {
    current = path.join(current, part);
    const found = recoveryStat(current);
    if (found && (!found.isDirectory() || found.isSymbolicLink())) throw new Error("Noncanonical recovery directory");
    if (!found) { if (!create) return false; mkdirSync(current); }
  }
  return true;
}
export function recoveryJson(file: string): unknown | null {
  const found = recoveryStat(file);
  if (!found) return null;
  if (!found.isFile() || found.isSymbolicLink() || found.size > 1024n * 1024n) throw new Error("Unsafe ownership marker");
  const fd = openSync(file, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const opened = fstatSync(fd, { bigint: true });
    if (JSON.stringify(recoveryIdentity(opened)) !== JSON.stringify(recoveryIdentity(found))) throw new Error("Ownership marker changed");
    return JSON.parse(readFileSync(fd, "utf8"));
  } finally { closeSync(fd); }
}

export type RecoveryMount = {
  state: "verified" | "unavailable"; contentId: string | null; reason: string;
  root: string; contentRoot: string; viewRoot: string; evidence: unknown;
};
/** The exact existing movie-content-mount pin is also used by owned TV storage. Never initializes it. */
export type MountRead = Pick<SettingsStore, "getJsonState"> | { mountPin(root: string): string | null };
export function readMountPin(repo: MountRead, contentRoot: string) {
  if ("mountPin" in repo) return repo.mountPin(contentRoot);
  return repo.getJsonState<string>(`movie-content-mount:${createHash("sha256").update(path.resolve(contentRoot)).digest("hex")}`);
}
export function observeRecoveryMount(repo: MountRead, root: string, kind: "movies" | "tv" | "objects"): RecoveryMount {
  const contentRoot = kind === "objects" ? root : path.join(root, "objects"), viewRoot = path.join(root, "views", "plex", kind);
  try {
    if (!recoveryDirectory(root) || !recoveryDirectory(contentRoot) || realpathSync(root) !== root)
      throw new Error("Missing root");
    const pin = readMountPin(repo, contentRoot);
    const marker = z.object({ id: z.string().uuid() }).parse(recoveryJson(path.join(contentRoot, ".podible-content.json")));
    if (kind !== "objects" && (!pin || marker.id !== pin)) throw new Error("Unpinned or replaced mount");
    return { state: "verified", contentId: marker.id, root, contentRoot, viewRoot,
      reason: kind==="objects" ? "Storage marker verified; individual object proof required." : "Canonical root and existing retained mount pin match the content marker; absence can be inspected.",
      evidence: [marker.id, ...[root, contentRoot].map((directory) => {
        const found = recoveryStat(directory)!;
        return [found.dev, found.ino, found.mode].map(String);
      }), recoveryIdentity(recoveryStat(path.join(contentRoot, ".podible-content.json")))],
    };
  } catch {
    return { state: "unavailable", contentId: null, root, contentRoot, viewRoot, evidence: null,
      reason: "Owned mount is missing, uninitialized, replaced, or noncanonical. Missing bytes are not established; recovery is blocked.",
    };
  }
}

// A verified volume alone cannot prove a lost file. The object receipt
// binds the publication to one path, volume, source and measured inode.
export function observeManagedObject(mount:RecoveryMount, file:{relativePath:string;sizeBytes:number}, id:string) {
  const full = recoveryContained(mount.contentRoot,file.relativePath);
  if (mount.state !== "verified" || !mount.contentId || !recoveryDirectory(path.dirname(full))) throw Error("Unknown storage");
  const proof = readManagedObject(mount.contentRoot,full,{id,sizeBytes:file.sizeBytes,contentOwner:mount.contentId});
  if (!proof) throw Error("Missing object receipt");
  return { presence: proof.presence, evidence: [proof,recoveryIdentity(recoveryStat(full))] };
}

// Absolute inventory objects carry their own mount-bound finalization receipt.
// The marker alone does not establish ownership on an empty replacement volume.
export function observeFinalizedFile(mount:RecoveryMount, file:{id:string;relativePath:string;sizeBytes:number}) {
  try {
    const full = recoveryContained(mount.contentRoot,file.relativePath);
    if (mount.state !== "verified" || !recoveryDirectory(path.dirname(full))) throw Error();
    const found = recoveryStat(full);
    if (adoptedFilePath.test(file.relativePath)) {
      const id = path.basename(path.dirname(full));
      if (readManagedObject(mount.contentRoot,full)) return observeManagedObject(mount,file,id);
      if (!file.id.startsWith("asset:")) throw Error();
      const parent = path.dirname(full);
      const proof = adoptedRecordSchema.parse(recoveryJson(path.join(parent, adoptedRecordName)));
      const view = path.dirname(path.dirname(mount.contentRoot));
      const manifest = manifestSchema.parse(recoveryJson(path.join(view,".podible-view.json")));
      if (manifest.contentId!==mount.contentId || recoveryStat(path.join(view,".podible-view-pending.json")) ||
          !Object.values(manifest.files).some(paths=>paths.length===1 && paths[0]===file.relativePath) ||
          proof.name!==path.basename(full) || proof.size!==String(file.sizeBytes) ||
          (found && (!found.isFile() || !matchesIdentity(found, proof)))) throw Error();
      return {presence:found ? "present" as const : "missing" as const,evidence:[proof,recoveryIdentity(found)]};
    }
    const proof = finalizedSchema.parse(recoveryJson(finalizationPath(full)));
    if (proof.contentOwner !== mount.contentId || proof.sizeBytes !== file.sizeBytes ||
        proof.relativePath !== file.relativePath || (!file.id.startsWith("asset:") && proof.id !== file.id) ||
        proof.relativePath !== objectPath(proof.id, path.extname(full).toLowerCase())) throw Error();
    if (found && (!found.isFile() || String(found.dev)!==proof.device || String(found.ino)!==proof.inode ||
        String(found.mtimeNs)!==proof.mtimeNs || String(found.ctimeNs)!==proof.ctimeNs || found.size!==BigInt(file.sizeBytes))) throw Error();
    return {presence:found ? "present" as const : "missing" as const,evidence:[proof,recoveryIdentity(found)]};
  } catch { return {presence:"unknown" as const,evidence:null}; }
}

const manifestSchema = z.object({ contentId: z.string().uuid(), files: z.record(z.string(), z.array(z.string()).max(20)) }).strict();
export type RecoveryView = RecoveryResource["view"] & {
  evidence: unknown;
  fence?: [exists: boolean, marker: ReturnType<typeof recoveryIdentity>, pending: null, ...paths: unknown[]];
  manifest?: z.infer<typeof manifestSchema>;
  update?: string;
};

/** Under the writer reuse only the validated manifest, never the pending marker or path observations. */
export function observeRecoveryView(mount: RecoveryMount, entries: LibraryViewEntry[], verified?: RecoveryView): RecoveryView {
  const unknown: RecoveryView = { state: "unknown", files: [], evidence: null };
  if (mount.state !== "verified") return unknown;
  try {
    const exists = recoveryDirectory(mount.viewRoot);
    const marker = path.join(mount.viewRoot, ".podible-view.json");
    const identity = recoveryIdentity(recoveryStat(marker));
    if (exists && recoveryStat(path.join(mount.viewRoot, ".podible-view-pending.json"))) return unknown;
    if (verified && JSON.stringify(verified.fence?.[1]) !== JSON.stringify(identity)) return unknown;
    if (!identity && exists) {
      const directory = opendirSync(mount.viewRoot);
      try { if (directory.readSync()) return unknown; } finally { directory.closeSync(); }
    }
    const manifest = verified?.manifest ?? (identity ? manifestSchema.parse(recoveryJson(marker)) : { contentId: mount.contentId!, files: {} });
    if (manifest.contentId !== mount.contentId) return unknown;
    if (!verified) {
      for (const [relative, sources] of Object.entries(manifest.files)) {
        recoveryContained(mount.viewRoot, relative);
        for (const source of sources) recoveryContained(mount.contentRoot, source);
      }
      if (JSON.stringify(recoveryIdentity(recoveryStat(marker))) !== JSON.stringify(identity)) return unknown;
    }
    // Preserve the pre-existing revision inputs for unreceipted targets on retry.
    const fence: RecoveryView["fence"] = [exists, identity, null];
    const evidence: unknown[] = [manifest];
    const files: RecoveryView["files"] = [];
    let additions: typeof manifest.files | undefined;
    for (const entry of entries) {
      const destination = recoveryContained(mount.viewRoot, entry.relativePath);
      const parent = recoveryDirectory(path.dirname(destination));
      const found = parent ? recoveryStat(destination) : null;
      const link = found?.isSymbolicLink() ? readlinkSync(destination) : null;
      const source = path.relative(mount.contentRoot, entry.contentPath);
      recoveryContained(mount.contentRoot, source);
      const sources = manifest.files[entry.relativePath] ?? [];
      const owned = sources.includes(source);
      if (!owned && !verified) {
        if (sources.length >= 20) return unknown;
        additions ??= Object.create(null) as typeof manifest.files;
        additions[entry.relativePath] = [...sources, source];
      }
      let presence: RecoveryView["files"][number]["presence"] = "missing";
      if (link !== null) {
        presence = owned && path.resolve(path.dirname(destination), link) === entry.contentPath ? "present" : "conflict";
      } else if (found) {
        const canonical = recoveryStat(entry.contentPath);
        presence = found.isFile() && canonical?.isFile() && !canonical.isSymbolicLink() &&
          found.dev === canonical.dev && found.ino === canonical.ino ? "present" : "conflict";
      }
      files.push({ relativePath: entry.relativePath, presence });
      const stat = recoveryIdentity(found);
      evidence.push(parent ? [stat, link] : null);
      fence.push([entry.relativePath, parent, stat, link]);
    }
    const update = additions && JSON.stringify({ contentId: manifest.contentId, files: { ...manifest.files, ...additions } });
    return { state: !entries.length ? "not-selected" : files.some((file) => file.presence === "conflict") ? "conflict"
      : files.some((file) => file.presence === "missing") ? "missing" : "present", files, manifest, fence, evidence, update };
  } catch { return unknown; }
}

function durableJson(file: string, value: string) {
  const temporary = `${file}-recovery-${randomUUID()}`;
  const fd = openSync(temporary, "wx", 0o600);
  try { writeFileSync(fd, value); fsyncSync(fd); } finally { closeSync(fd); }
  renameSync(temporary, file);
  const directory = openSync(path.dirname(file), "r");
  try { fsyncSync(directory); } finally { closeSync(directory); }
}

/** Synchronous, additive, idempotent replay. Never unlinks/overwrites any content or view entry. */
export function repairRecoveryView(mount: RecoveryMount, entries: LibraryViewEntry[], expected: RecoveryView) {
  const current = observeRecoveryView(mount, entries, expected);
  if (JSON.stringify(current.fence) !== JSON.stringify(expected.fence) ||
      !["present", "missing"].includes(current.state)) throw new Error("Recovery view changed or is unsupported");
  recoveryDirectory(mount.viewRoot, true);
  // Persist ownership before adding links. A failed receipt/write is safe to inspect and retry.
  if (expected.update) durableJson(path.join(mount.viewRoot, ".podible-view.json"), expected.update);
  for (const entry of entries) {
    const destination = recoveryContained(mount.viewRoot, entry.relativePath);
    recoveryDirectory(path.dirname(destination), true);
    if (recoveryStat(destination)) continue;
    const source=recoveryStat(entry.contentPath);
    if (!source?.isFile()) throw Error("Missing publication source");
    publicationView(entry.contentPath,destination,{
      dev:String(source.dev),ino:String(source.ino),size:String(source.size),
    }).restore();
    const directory = openSync(path.dirname(destination), "r");
    try { fsyncSync(directory); } finally { closeSync(directory); }
  }
  if (observeRecoveryView(mount, entries, expected.update ? undefined : expected).state !== "present")
    throw new Error("Recovery view could not be verified");
}
