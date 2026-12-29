import { assertActive, type Lease } from "@podible/application/capabilities";
import type { StorageRoots } from "./managed-roots";
import path from "node:path";
import { constants, promises as fs, lstatSync, realpathSync, symlinkSync } from "node:fs";
import { z } from "zod";
import { formatJobs } from "@podible/application/formats";
import { managedRoots } from "./managed-roots";
import { managedPaths } from "./managed-storage";
import type { CrossSeedRepo, OptimisticRegistration } from "./cross-seed-state";
import { captureReuseFile, captureReuseRoot, publishedReuseLayoutCapabilities } from "./reuse-layout";
import { reuseDigest } from "@podible/application/reuse-digest";

const layoutReceiptSchema = z.object({
  version: z.literal(1), planId: z.string(), definitionDigest: z.string(),
  capabilities: z.object({ cow: z.enum(["clone-force", "unavailable"]),
    symlinkMode: z.enum(["never", "verified-read-only", "optimistic-read-only"]) }),
  generation: z.object({ device: z.string(), inode: z.string() }),
  files: z.array(z.object({ path: z.string(), kind: z.enum(["symlink", "clone", "missing"]),
    device: z.string().optional(), inode: z.string().optional() })).max(100_000),
});

export async function readLayoutReceipt(generation: string) {
  const marker = path.join(generation, ".podible-reuse-layout.json");
  const handle = await fs.open(marker, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const before = await handle.stat({ bigint: true });
    if (!before.isFile() || before.nlink !== 1n || before.size > 32n * 1024n * 1024n)
      throw new Error("Invalid layout receipt file");
    const bytes = await handle.readFile();
    const after = await handle.stat({ bigint: true }), current = await fs.lstat(marker, { bigint: true });
    const identity = (stat: typeof before) => [stat.dev, stat.ino, stat.size, stat.mtimeNs, stat.ctimeNs].map(String).join(":");
    if (BigInt(bytes.length) !== before.size || identity(before) !== identity(after) || identity(before) !== identity(current))
      throw new Error("Layout receipt changed");
    return layoutReceiptSchema.parse(JSON.parse(bytes.toString("utf8")));
  } finally { await handle.close(); }
}

/** Opens only ownership metadata and stats. Never hashes or reads media payloads. */
export async function validateSeedLayout(ctx: Lease & {
  repo: { crossSeed: Pick<CrossSeedRepo, "receipt"> };
  getSettings(): StorageRoots;
}, registration: OptimisticRegistration, missing?: MissingLink[]) {
  const receipt = ctx.repo.crossSeed.receipt(registration.operationId)!;
  const settings = ctx.getSettings(), scope = receipt.command.scope;
  const expectedRoot = formatJobs[scope.media].rootId;
  const profile = managedRoots[expectedRoot], configured = profile.storageRoot(settings);
  const managed = await fs.realpath(configured);
  if (profile.layout === "objects" && managed !== path.resolve(configured))
    throw new Error("Reuse storage root traverses a symlink");
  const { downloadRoot: downloads } = managedPaths(expectedRoot, managed);
  return verifySeedLayout(ctx,registration,expectedRoot,downloads,missing);
}

export function assertSeedMembers(downloads:string, registration:Pick<OptimisticRegistration,"location"|"plan">,
  members:readonly {index:number;path:string;size?:number}[]) {
  const root = path.resolve(downloads,registration.location.relativePath);
  const files = registration.plan.files;
  if (members.length !== files.length || new Set(members.map(m=>m.index)).size !== files.length ||
      members.some(({index,path:name,size}) => !files[index] || (size !== undefined && files[index]!.size !== size) ||
        path.resolve(root,files[index]!.candidatePath) !== name))
    throw Error("Reuse requires the exact active files");
}

export type MissingLink={leaf:string;restore():void};
export async function verifySeedLayout(ctx: Lease, registration:Pick<OptimisticRegistration,"ref"|"location"|"planId"|"plan">,
  expectedRoot:string, downloads:string, missing?:MissingLink[]) {
  if (registration.location.rootId !== expectedRoot || path.isAbsolute(registration.location.relativePath) ||
    registration.location.relativePath.split(/[\\/]/).some(part => !part || part === "." || part === ".."))
    throw new Error("Optimistic registry location is not bounded");
  const root = await captureReuseRoot({ rootPath: path.join(downloads, "reuse"),
    markerName: ".podible-reuse-root.json", ownerId: registration.ref.clientId });
  const capabilities = await publishedReuseLayoutCapabilities(root, registration.plan);
  if (!capabilities) throw new Error("Optimistic layout ownership changed");
  const data = await fs.realpath(path.join(root.path, registration.planId, "data"));
  if (data !== path.resolve(downloads, registration.location.relativePath) || !data.startsWith(root.path + path.sep))
    throw new Error("Optimistic layout differs from its registered location");
  const generation = path.dirname(data), generationStat = await fs.lstat(generation, { bigint: true });
  const layout = await readLayoutReceipt(generation);
  if (!generationStat.isDirectory() || layout.planId !== registration.planId ||
    layout.generation.device !== String(generationStat.dev) || layout.generation.inode !== String(generationStat.ino) ||
    reuseDigest(layout.capabilities) !== reuseDigest(capabilities) ||
    layout.definitionDigest !== reuseDigest({ id: registration.planId, root, capabilities }) ||
    layout.files.length !== registration.plan.files.length) throw new Error("Optimistic layout receipt changed");
  for (const [index, file] of registration.plan.files.entries()) {
    assertActive(ctx);
    if (!file.source || file.size !== file.source.size) throw new Error("Optimistic member is not fully mapped");
    const current = await captureReuseFile({ root: file.source.root, sourceId: file.source.id, sourcePath: file.source.path,
      sourceTorrentId: file.source.sourceTorrentId, sha256: file.source.identity.sha256, hash: false });
    if (reuseDigest(current) !== reuseDigest(file.source)) throw new Error("Optimistic source identity changed");
    const leaf = path.resolve(data, file.candidatePath);
    if (!leaf.startsWith(data + path.sep) || await fs.realpath(path.dirname(leaf)) !== path.dirname(leaf))
      throw new Error("Optimistic member left its captured source");
    const recorded = layout.files[index];
    if (recorded.path !== file.candidatePath) throw new Error("Optimistic member receipt changed");
    const output = lstatSync(leaf, { bigint:true, throwIfNoEntry:false });
    if (!output) {
      if (!missing || recorded.kind!=="symlink" || capabilities.symlinkMode==="never")
        throw Error("Missing seed member");
      const parent=path.dirname(leaf);
      const before=lstatSync(parent,{bigint:true});
      missing.push({leaf,restore() {
        assertActive(ctx);
        const source=lstatSync(current.path,{bigint:true});
        const dir=lstatSync(parent,{bigint:true});
        if (realpathSync(parent)!==parent || dir.dev!==before.dev || dir.ino!==before.ino ||
            !source.isFile() || source.nlink!==1n || (source.mode&0o222n)!==0n || realpathSync(current.path)!==current.path ||
            String(source.dev)!==current.identity.device || String(source.ino)!==current.identity.inode ||
            String(source.mtimeNs)!==current.identity.mtimeNs || String(source.ctimeNs)!==current.identity.ctimeNs ||
            source.size!==BigInt(current.size)) throw Error("Seed repair source or destination changed");
        symlinkSync(current.path,leaf);
      }});
      continue;
    }
    if (recorded.kind === "symlink") {
      if (capabilities.symlinkMode === "never" || !output.isSymbolicLink() || await fs.readlink(leaf) !== file.source.path)
        throw new Error("Optimistic member left its captured source");
    } else if (recorded.kind !== "clone" || capabilities.cow !== "clone-force" || !output.isFile() ||
      output.size !== BigInt(file.size) || output.nlink !== 1n || String(output.dev) !== recorded.device ||
      String(output.ino) !== recorded.inode || registration.plan.sources.some(source =>
        source.identity.device === String(output.dev) && source.identity.inode === String(output.ino)))
      throw new Error("Optimistic clone identity changed or aliases source bytes");
  }
  return downloads;
}
