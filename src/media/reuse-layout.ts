import { renameNoReplace } from "./managed-object";
import bencode from "bencode";
import { inspectMetainfo } from "./metainfo";
import { torrentFileRole } from "./content-file-role";
import type { ReuseCandidateManifest } from "./reuse-plan";
import { constants, promises as fs } from "node:fs";
import type { BigIntStats } from "node:fs";
import { createHash, randomUUID } from "node:crypto";
import path from "node:path";
import { assertReusePath, planContentReuse, type ReuseFileIdentity, type ReusePlan, type ReuseRootSnapshot, type ReuseSourceFile } from "./reuse-plan";
import { reuseDigest } from "@podible/application/reuse-digest";

const ROOT_MARKER = ".podible-reuse-root.json";
const LAYOUT_MARKER = ".podible-reuse-layout.json";
const READ = constants.O_RDONLY | constants.O_NOFOLLOW;

function statIdentity(stat: BigIntStats) {
  if (!stat.isFile() || stat.size > BigInt(Number.MAX_SAFE_INTEGER))
    throw new Error("Reuse source is not a regular bounded file");
  return { device: String(stat.dev), inode: String(stat.ino), size: Number(stat.size),
    mtimeNs: String(stat.mtimeNs), ctimeNs: String(stat.ctimeNs) };
}

async function directory(directoryPath: string) {
  if (path.resolve(directoryPath) !== directoryPath || (await fs.realpath(directoryPath)) !== directoryPath)
    throw new Error("Reuse directory traverses a symlink");
  const stat = await fs.lstat(directoryPath, { bigint: true });
  if (!stat.isDirectory()) throw new Error("Reuse root is not a directory");
  return stat;
}

async function readOwnedJson(filePath: string, maxBytes: number): Promise<{ value: unknown; identity: ReuseFileIdentity & { sha256: string } }> {
  const handle = await fs.open(filePath, READ);
  try {
    const before = statIdentity(await handle.stat({ bigint: true }));
    if (before.size > maxBytes) throw new Error("Ownership marker is too large");
    const bytes = await handle.readFile();
    const after = statIdentity(await handle.stat({ bigint: true }));
    const current = statIdentity(await fs.lstat(filePath, { bigint: true }));
    if (bytes.length !== before.size || reuseDigest(before) !== reuseDigest(after) ||
      reuseDigest(current) !== reuseDigest(before)) throw new Error("Ownership marker changed");
    return { value: JSON.parse(bytes.toString("utf8")), identity: {
      ...before, sha256: createHash("sha256").update(bytes).digest("hex"),
    } };
  } finally {
    await handle.close();
  }
}

export async function captureReuseRoot(input: {
  rootPath: string; markerName: string; ownerId?: string;
}): Promise<ReuseRootSnapshot> {
  assertReusePath(input.markerName);
  if (input.markerName.includes("/")) throw new Error("Ownership marker must be a root file");
  const stat = await directory(input.rootPath);
  const marker = await readOwnedJson(path.join(input.rootPath, input.markerName), 16 * 1024);
  const ownerId = (marker.value as { id?: unknown } | null)?.id;
  if (typeof ownerId !== "string" || !ownerId || ownerId.length > 256 ||
    (input.ownerId !== undefined && ownerId !== input.ownerId) || marker.identity.device !== String(stat.dev))
    throw new Error("Invalid reuse root ownership marker");
  return { path: input.rootPath, device: String(stat.dev), inode: String(stat.ino),
    marker: { name: input.markerName, ownerId, sha256: marker.identity.sha256,
      device: marker.identity.device, inode: marker.identity.inode } };
}

async function assertRoot(root: ReuseRootSnapshot) {
  const current = await captureReuseRoot({ rootPath: root.path, markerName: root.marker.name, ownerId: root.marker.ownerId });
  if (reuseDigest(current) !== reuseDigest(root)) throw new Error("Reuse root mount, inode or marker changed");
}

async function syncDirectory(directoryPath: string) {
  const handle = await fs.open(directoryPath, READ | constants.O_DIRECTORY);
  try { await handle.sync(); } finally { await handle.close(); }
}

/** Initializes only an empty, real directory; never claims pre-existing foreign data. */
export async function prepareReuseLayoutRoot(input: {
  rootPath: string; ownerId: string;
}): Promise<ReuseRootSnapshot> {
  if (!input.ownerId || input.ownerId.length > 256) throw new Error("Invalid reuse root owner");
  if (path.resolve(input.rootPath) !== input.rootPath) throw new Error("Reuse root must be an absolute normalized path");
  try { await fs.mkdir(input.rootPath, { mode: 0o700 }); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error; }
  await directory(input.rootPath);
  const markerPath = path.join(input.rootPath, ROOT_MARKER);
  const existing = await fs.lstat(markerPath).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (!existing) {
    if ((await fs.readdir(input.rootPath)).length) throw new Error("Refusing to claim nonempty reuse root");
    const handle = await fs.open(markerPath, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
    try { await handle.writeFile(JSON.stringify({ version: 1, id: input.ownerId })); await handle.sync(); }
    finally { await handle.close(); }
    await syncDirectory(input.rootPath);
  }
  return captureReuseRoot({ rootPath: input.rootPath, markerName: ROOT_MARKER, ownerId: input.ownerId });
}

export async function captureReuseFile(input: {
  root: ReuseRootSnapshot; sourceId: string; sourcePath: string; sourceTorrentId?: string;
  /** Preserve recorded metadata for identity comparisons; never read the payload. */
  sha256?: string | null; hash?: false;
}): Promise<ReuseSourceFile> {
  await assertRoot(input.root);
  if (!input.sourceId || path.resolve(input.sourcePath) !== input.sourcePath ||
    !input.sourcePath.startsWith(`${input.root.path}${path.sep}`) ||
    input.sourcePath === path.join(input.root.path, input.root.marker.name) ||
    (await fs.realpath(input.sourcePath)) !== input.sourcePath)
    throw new Error("Reuse source escapes owned root or traverses a symlink");
  if (input.sha256 != null && !/^[a-f0-9]{64}$/.test(input.sha256)) throw new Error("Invalid cached source digest");
  const identity: ReuseFileIdentity = {
    ...await sourceStat(input.sourcePath), ...(input.sha256 !== undefined ? { sha256: input.sha256 } : {}),
  };
  if (identity.device !== input.root.device) throw new Error("Reuse source is on a different mount");
  await assertRoot(input.root);
  return { id: input.sourceId, path: input.sourcePath, size: identity.size,
    sourceTorrentId: input.sourceTorrentId, root: structuredClone(input.root), identity };
}

async function assertSource(source: ReuseSourceFile) {
  const current = await captureReuseFile({ root: source.root, sourceId: source.id,
    sourcePath: source.path, sourceTorrentId: source.sourceTorrentId,
    sha256: source.identity.sha256 });
  if (reuseDigest(current) !== reuseDigest(source)) throw new Error("Owned reuse source identity or digest changed");
}

// V1 pieces can span files. Retain only a bounded read buffer and one digest,
// and distinguish unequal bytes from a source or ownership change.
export async function matchesReusePieces(sources: readonly ReuseSourceFile[], metainfo: Uint8Array,
  expectedHash: string, active: () => void) {
  const candidate = reuseCandidate(metainfo, expectedHash);
  if (!candidate.v1 || sources.length !== candidate.files.length ||
      sources.some((source,i) => source.size !== candidate.files[i]!.size)) throw Error("Changed prefill manifest");
  const { pieceHashes, pieceLength } = candidate.v1;
  const buffer = Buffer.allocUnsafe(Math.min(pieceLength, 1024 * 1024));
  let hash = createHash("sha1"), index = 0, used = 0, matches = true;
  for (const source of sources) {
    active();
    const handle = await fs.open(source.path, READ);
    try {
      const stat = statIdentity(await handle.stat({ bigint: true }));
      if (stat.device !== source.identity.device || stat.inode !== source.identity.inode ||
          stat.size !== source.size || stat.mtimeNs !== source.identity.mtimeNs || stat.ctimeNs !== source.identity.ctimeNs)
        throw Error("Reuse source changed before verification");
      let remaining = source.size, checked = 0;
      while (remaining && matches) {
        const length = Math.min(buffer.length, pieceLength - used, remaining);
        const { bytesRead } = await handle.read(buffer, 0, length, null);
        if (!bytesRead) throw Error("Truncated reuse source");
        hash.update(buffer.subarray(0, bytesRead));
        remaining -= bytesRead;
        checked += bytesRead;
        if (checked >= 64 * 1024 * 1024) { active(); checked = 0; }
        used += bytesRead;
        if (used === pieceLength) {
          matches = hash.digest("hex") === pieceHashes[index++];
          hash = createHash("sha1");
          used = 0;
        }
      }
    } finally { await handle.close(); }
    if (!matches) break;
  }
  if (used) matches = hash.digest("hex") === pieceHashes[index++];
  // An interrupted read or a changed source must never authorize a fresh add.
  for (const source of sources) await assertSource(source);
  active();
  return matches && index === pieceHashes.length;
}

/** Prepopulate a private writable reservation; never give a downloader a shared inode. */
export async function prefillReuseFile(source: ReuseSourceFile, destination: string, active: () => void) {
  return clonePrivateFile(source,destination,active,()=>assertSource(source));
}

// An incomplete file is useful only as a private CoW snapshot. The client
// must rehash it against the new manifest before any bytes count as present.
export async function clonePartialFile(file:string,destination:string,active:()=>void) {
  const identity=await sourceStat(file);
  const verify=async()=>{
    if (await fs.realpath(file)!==file || (await fs.lstat(file)).nlink!==1 ||
        reuseDigest(await sourceStat(file))!==reuseDigest(identity)) throw Error("Partial download changed during clone");
  };
  return clonePrivateFile({path:file,size:identity.size,identity},destination,active,verify);
}

async function clonePrivateFile(source: Pick<ReuseSourceFile,"path"|"identity"|"size">,destination:string,
  active:()=>void,verify:()=>Promise<void>) {
  await verify();
  const temporary = `${destination}.${randomUUID()}.prefill`;
  try {
    try { await fs.copyFile(source.path, temporary, constants.COPYFILE_EXCL | constants.COPYFILE_FICLONE_FORCE); }
    catch (error) {
      if (!isCloneUnsupported(error)) throw error;
      return false;
    }
    await verify();
    const handle = await fs.open(temporary, READ);
    try {
      const copy = statIdentity(await handle.stat({ bigint: true }));
      if (copy.size !== source.size || (copy.device === source.identity.device && copy.inode === source.identity.inode))
        throw new Error("Reuse prefill is not a complete private file");
      await handle.chmod(0o644);
      await handle.sync();
    } finally { await handle.close(); }
    if (await maybeStat(destination)) throw new Error("Prefill destination already exists");
    active();
    renameNoReplace(temporary,destination);
    await syncDirectory(path.dirname(destination));
    return true;
  } finally { await fs.unlink(temporary).catch(error => { if (error.code !== "ENOENT") throw error; }); }
}

async function sourceStat(filePath: string) {
  const handle = await fs.open(filePath, READ);
  try {
    const stat = statIdentity(await handle.stat({ bigint: true }));
    if (reuseDigest(statIdentity(await fs.lstat(filePath, { bigint: true }))) !== reuseDigest(stat))
      throw new Error("Reuse source changed while capturing identity");
    return stat;
  } finally { await handle.close(); }
}

function rebuildPlan(plan: ReusePlan) {
  const rebuilt = planContentReuse({ candidate: plan.candidate, sources: plan.sources,
    bindings: plan.bindings, policy: plan.policy });
  if (rebuilt.id !== plan.id || plan.version !== 1) throw new Error("Reuse plan identity changed");
  return rebuilt;
}

export interface ReuseLayoutCapabilities {
  /** This means the adapter guarantees no repair/download writes, not just a paused torrent. */
  symlinkMode: "never" | "verified-read-only" | "optimistic-read-only";
  cow: "clone-force" | "unavailable";
}

export type ReuseLayoutResult =
  | { status: "ready"; layoutPath: string; dataPath: string; plan: ReusePlan; replay: boolean }
  | { status: "unsupported"; reason: string }
  | { status: "rejected"; reason: string; plan: ReusePlan };

interface LayoutReceipt {
  version: 1;
  planId: string;
  definitionDigest: string;
  capabilities: ReuseLayoutCapabilities;
  generation: { device: string; inode: string };
  files: Array<{ path: string; kind: "symlink" | "clone" | "missing"; device?: string; inode?: string }>;
}

async function regularDirectories(root: string, relative: string) {
  const parts = relative.split("/").slice(0, -1);
  let current = root;
  for (const part of parts) {
    current = path.join(current, part);
    try { await fs.mkdir(current, { mode: 0o700 }); }
    catch (error) { if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error; }
    await directory(current);
  }
}

async function maybeStat(filePath: string) {
  return fs.lstat(filePath, { bigint: true }).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
}

function isCloneUnsupported(error: unknown) {
  return ["ENOTSUP", "EOPNOTSUPP", "EXDEV", "ENOSYS", "EINVAL"].includes((error as NodeJS.ErrnoException).code ?? "");
}

/** Recover a published mode after a lost journal checkpoint; materialization still fully validates it. */
export async function publishedReuseLayoutCapabilities(root: ReuseRootSnapshot, plan: Pick<ReusePlan, "id">,
  expectedDataPath?: string): Promise<ReuseLayoutCapabilities | null> {
  if (!/^[a-f0-9]{64}$/.test(plan.id)) throw new Error("Invalid reuse plan id");
  await assertRoot(root);
  const pointer = path.join(root.path, plan.id);
  if (!await maybeStat(pointer)) return null;
  const target = await fs.readlink(pointer);
  if (!new RegExp(`^\\.podible-reuse-${plan.id}-[a-f0-9-]{36}$`).test(target))
    throw new Error("Reuse layout collision: foreign generation");
  const generation = path.join(root.path, target);
  if (expectedDataPath && path.join(generation, "data") !== expectedDataPath)
    throw new Error("Reuse generation differs from registered path");
  const stat = await directory(generation);
  const receipt = (await readOwnedJson(path.join(generation, LAYOUT_MARKER), 32 * 1024 * 1024)).value as LayoutReceipt;
  if (receipt.version !== 1 || receipt.planId !== plan.id ||
    receipt.generation.device !== String(stat.dev) || receipt.generation.inode !== String(stat.ino) ||
    !["never", "verified-read-only", "optimistic-read-only"].includes(receipt.capabilities?.symlinkMode) ||
    !["clone-force", "unavailable"].includes(receipt.capabilities?.cow) ||
    receipt.definitionDigest !== reuseDigest({ id: plan.id, root, capabilities: receipt.capabilities }))
    throw new Error("Reuse layout receipt or generation identity changed");
  return receipt.capabilities;
}

/** Publishes one fully staged generation through an exclusive deterministic pointer. */
export async function materializeReuseLayout(input: {
  plan: ReusePlan; root: ReuseRootSnapshot; capabilities: ReuseLayoutCapabilities;
  /** Client mode stages likely bytes without pre-reading them; parent enforces the post-check budget. */
  verification?: "optimistic";
}): Promise<ReuseLayoutResult> {
  const { root, capabilities } = input;
  const optimistic = input.verification === "optimistic";
  if (input.verification !== undefined && !optimistic)
    throw new Error("Unsupported reuse verification mode");
  if (!["never", "verified-read-only", "optimistic-read-only"].includes(capabilities.symlinkMode) ||
    !["clone-force", "unavailable"].includes(capabilities.cow)) throw new Error("Invalid reuse client capabilities");
  await assertRoot(root);
  for (const source of input.plan.sources)
    if (source.root.path === root.path || source.root.path.startsWith(`${root.path}${path.sep}`) ||
      root.path.startsWith(`${source.root.path}${path.sep}`)) throw new Error("Reuse source and destination roots must be separate");
  if (capabilities.symlinkMode === "optimistic-read-only" && !optimistic)
    throw new Error("Optimistic links require the seed-only optimistic path");
  const plan = rebuildPlan(input.plan);
  if (!optimistic && capabilities.symlinkMode === "verified-read-only")
    return { status: "unsupported", reason: "Local piece verification is not supported" };
  if (plan.status === "rejected") return { status: "rejected", reason: plan.reasons.join("; "), plan };
  if (optimistic && plan.files.some(file => !file.source || file.source.size !== file.size))
    return { status: "unsupported", reason: "Optimistic seeding needs a complete exact-size layout; partial layouts require a client check" };
  const canLink = optimistic && capabilities.symlinkMode !== "never";
  for (const source of new Map(plan.files.flatMap((file) => file.source ? [[file.source.id, file.source] as const] : [])).values())
    await assertSource(source);
  const layoutPath = path.join(root.path, plan.id);
  const definitionDigest = reuseDigest({ id: plan.id, root, capabilities });

  async function replay(): Promise<ReuseLayoutResult | null> {
    const pointer = await maybeStat(layoutPath);
    if (!pointer) return null;
    if (!pointer.isSymbolicLink()) throw new Error("Reuse layout collision: destination is not an owned pointer");
    const target = await fs.readlink(layoutPath);
    if (!new RegExp(`^\\.podible-reuse-${plan.id}-[a-f0-9-]{36}$`).test(target))
      throw new Error("Reuse layout collision: foreign generation");
    const generation = path.join(root.path, target);
    const stat = await directory(generation);
    const receipt = (await readOwnedJson(path.join(generation, LAYOUT_MARKER), 32 * 1024 * 1024)).value as LayoutReceipt;
    if (receipt.version !== 1 || receipt.planId !== plan.id || receipt.definitionDigest !== definitionDigest ||
      receipt.generation.device !== String(stat.dev) || receipt.generation.inode !== String(stat.ino) ||
      !Array.isArray(receipt.files) || receipt.files.length !== plan.files.length)
      throw new Error("Reuse layout receipt or generation identity changed");
    const data = path.join(generation, "data");
    await directory(data);
    for (let index = 0; index < plan.files.length; index++) {
      const file = plan.files[index];
      const recorded = receipt.files[index];
      if (recorded.path !== file.candidatePath) throw new Error("Reuse layout receipt path changed");
      await checkParents(data, file.candidatePath);
      const destination = path.join(data, file.candidatePath);
      const output = await maybeStat(destination);
      if (recorded.kind === "missing" && !output) continue;
      if (!output) throw new Error("Reuse layout file disappeared");
      if (recorded.kind === "symlink") {
        if (!canLink ||
          !output.isSymbolicLink() || (await fs.readlink(destination)) !== file.source?.path)
          throw new Error("Reuse symlink changed or is no longer verified");
      } else if ((recorded.kind !== "clone" && recorded.kind !== "missing") ||
        !output.isFile() || output.size !== BigInt(file.size) ||
        (recorded.kind === "clone" && (String(output.dev) !== recorded.device || String(output.ino) !== recorded.inode)) ||
        plan.sources.some((source) => source.identity.device === String(output.dev) && source.identity.inode === String(output.ino)))
        throw new Error("Reuse writable file identity changed or aliases source bytes");
    }
    await assertRoot(root);
    return { status: "ready", layoutPath, dataPath: path.join(layoutPath, "data"), plan, replay: true };
  }

  const existing = await replay();
  if (!canLink && (!optimistic || !existing) && plan.files.some(file => file.source?.identity.sha256 != null))
    throw new Error("Cannot validate cached source digest for writable reuse");
  if (existing) return existing;
  if (plan.files.some((file) => file.source && !canLink) && capabilities.cow === "unavailable")
    return { status: "unsupported", reason: "Writable reuse requires filesystem CoW cloning; full copies are not allowed" };

  const generation = path.join(root.path, `.podible-reuse-${plan.id}-${randomUUID()}`);
  await fs.mkdir(generation, { mode: 0o700 });
  let published = false;
  try {
    const generationStat = await directory(generation);
    if (String(generationStat.dev) !== root.device) throw new Error("Reuse generation crossed a mount");
    const data = path.join(generation, "data");
    await fs.mkdir(data, { mode: 0o700 });
    const files: LayoutReceipt["files"] = [];
    for (const file of plan.files) {
      await assertRoot(root);
      await regularDirectories(data, file.candidatePath);
      const destination = path.join(data, file.candidatePath);
      if (!file.source) { files.push({ path: file.candidatePath, kind: "missing" }); continue; }
      await assertSource(file.source);
      if (canLink) {
        await fs.symlink(file.source.path, destination);
        files.push({ path: file.candidatePath, kind: "symlink" });
        continue;
      }
      try {
        await fs.copyFile(file.source.path, destination, constants.COPYFILE_EXCL | constants.COPYFILE_FICLONE_FORCE);
      } catch (error) {
        if (isCloneUnsupported(error)) return { status: "unsupported", reason: `Filesystem does not support forced CoW clone (${(error as NodeJS.ErrnoException).code})` };
        throw error;
      }
      const clone = await sourceStat(destination);
      if ((clone.device === file.source.identity.device && clone.inode === file.source.identity.inode) ||
        clone.size !== file.source.size)
        throw new Error("CoW clone aliases source or copied different bytes");
      const permissions = await fs.open(destination, READ);
      try {
        const stat = await permissions.stat({ bigint: true });
        if (String(stat.dev) !== clone.device || String(stat.ino) !== clone.inode)
          throw new Error("CoW destination identity changed before chmod");
        await permissions.chmod(0o600);
      } finally { await permissions.close(); }
      const output = await fs.open(destination, constants.O_RDWR | constants.O_NOFOLLOW);
      try {
        const stat = await output.stat({ bigint: true });
        if (String(stat.dev) !== clone.device || String(stat.ino) !== clone.inode)
          throw new Error("CoW destination identity changed before write");
        await output.truncate(file.size);
        await output.chmod(0o600);
        await output.sync();
      } finally { await output.close(); }
      files.push({ path: file.candidatePath, kind: "clone", device: clone.device, inode: clone.inode });
    }
    for (const file of plan.files) if (file.source) await assertSource(file.source);
    const receipt: LayoutReceipt = { version: 1, planId: plan.id, definitionDigest, capabilities,
      generation: { device: String(generationStat.dev), inode: String(generationStat.ino) }, files };
    const marker = await fs.open(path.join(generation, LAYOUT_MARKER), "wx", 0o600);
    try { await marker.writeFile(JSON.stringify(receipt)); await marker.sync(); } finally { await marker.close(); }
    await syncTree(data);
    await syncDirectory(generation);
    await assertRoot(root);
    // symlink(2) is exclusive: unlike rename(2), it cannot replace an existing directory or layout.
    try { await fs.symlink(path.basename(generation), layoutPath, "dir"); published = true; }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      const winner = await replay();
      if (winner) return winner;
      throw new Error("Reuse layout publication race");
    }
    await syncDirectory(root.path);
    await assertRoot(root);
    return { status: "ready", layoutPath, dataPath: path.join(layoutPath, "data"), plan, replay: false };
  } finally {
    if (!published) {
      await assertRoot(root);
      await fs.rm(generation, { recursive: true, force: true });
    }
  }
}

async function checkParents(root: string, relative: string) {
  let current = root;
  for (const part of relative.split("/").slice(0, -1)) {
    current = path.join(current, part);
    await directory(current);
  }
}

async function syncTree(root: string): Promise<void> {
  for (const entry of await fs.readdir(root, { withFileTypes: true }))
    if (entry.isDirectory()) await syncTree(path.join(root, entry.name));
  await syncDirectory(root);
}

export function reuseCandidate(bytes: Uint8Array, expectedHash?: string): ReuseCandidateManifest {
  const meta = inspectMetainfo(bytes, expectedHash);
  const decoded = bencode.decode(Buffer.from(bytes)) as { info: { "piece length": number; pieces: Uint8Array } };
  const pieces = Buffer.from(decoded.info.pieces), pieceHashes: string[] = [];
  for (let i = 0; i < pieces.length; i += 20) pieceHashes.push(pieces.subarray(i, i + 20).toString("hex"));
  return { identity: { v1: meta.infoHash }, files: meta.files.map(file => ({ ...file,
    role: torrentFileRole(file.path) })),
    v1: { pieceLength: decoded.info["piece length"], pieceHashes } };
}

export async function stageSeedLayout(plan:ReusePlan, downloadRoot:string, ownerId:string, active:()=>void,
  materialize = materializeReuseLayout):Promise<
  {kind:"ready";dataPath:string;wait:number} | {kind:"unsupported"|"skipped";reason:string}
> {
  if (plan.status === "rejected" || !plan.summary.likelyReuseBytes)
    return {kind:"skipped",reason:plan.reasons.join("; ") || "No reusable registered files"};
  const destination = path.join(downloadRoot, "reuse");
  active();
  await fs.mkdir(downloadRoot, { recursive: true });
  if (await fs.realpath(downloadRoot) !== downloadRoot) throw new Error("Reuse download root traverses a symlink");
  const destinationRoot = await prepareReuseLayoutRoot({rootPath:destination,ownerId});
  active();
  if (plan.files.some(file => !file.source || file.source.size !== file.size))
    return { kind: "unsupported", reason: "Client cannot seed an incomplete layout without a bulk check; no hash scan was requested" };
  const staged = await materialize({ plan, root: destinationRoot,
    capabilities: await publishedReuseLayoutCapabilities(destinationRoot, plan) ?? { cow: "unavailable", symlinkMode: "optimistic-read-only" },
    verification: "optimistic" });
  if (staged.status !== "ready") return { kind: staged.status === "unsupported" ? "unsupported" : "skipped", reason: staged.reason };
  const dataPath = await fs.realpath(staged.dataPath);
  if (!dataPath.startsWith(destination + path.sep)) throw new Error("Optimistic reuse escaped its pinned root");
  // Transmission's native fast-add requires file mtimes strictly older than its second-resolution added date.
  let latestMtime = -Infinity;
  for (let start = 0; start < plan.files.length; start += 32) {
    active();
    const times = await Promise.all(plan.files.slice(start, start + 32).map(async file =>
      Number((await fs.stat(path.join(dataPath, file.candidatePath), { bigint: true })).mtimeNs / 1_000_000n)));
    latestMtime = Math.max(latestMtime, ...times);
  }
  const wait = Math.ceil(latestMtime / 1000) * 1000 + 1000 - Date.now();
  if (wait > 60_000) return { kind: "unsupported", reason: "Source modification time is in the future; refused a bulk client check" };
  return {kind:"ready",dataPath,wait};
}
