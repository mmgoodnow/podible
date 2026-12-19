import { ownsMaintenance } from "../worker/maintenance-operation";
import { assertWorkerActive } from "../worker/context";
import path from "node:path";
import { constants, promises as fs } from "node:fs";
import { z } from "zod";
import { workerLog, type WorkerContext } from "../worker/context";
import { managedClient } from "./managed-transmission";
import { formatJobs, managedRoots } from "./formats";
import { managedPaths } from "./managed-storage";
import { controlObservedSeed, registrationIdentity, sameFiles, seedControls } from "./transfer-controls";
import type { ItemServices, Registration, Transfer } from "./item-family";
import type { TorrentClient } from "./torrent-client";
import type { CrossSeedScope, OptimisticRegistration } from "./cross-seed-state";
import { captureReuseFile, captureReuseRoot, publishedReuseLayoutCapabilities } from "./reuse-layout";
import { assertReusePath, reuseDigest } from "./reuse-plan";
import { withRegistrationLock } from "./torrent-use";

const cursorKey = "cross-seed:optimistic-monitor-cursor";
const coverageCursorKey = "cross-seed:tv-layout-coverage-cursor";
export type CrossSeedMonitorAdapters = { client?: (scope: CrossSeedScope) => TorrentClient | Promise<TorrentClient> };

const layoutReceiptSchema = z.object({
  version: z.literal(1), planId: z.string(), definitionDigest: z.string(),
  capabilities: z.object({ cow: z.enum(["clone-force", "unavailable"]),
    symlinkMode: z.enum(["never", "verified-read-only", "optimistic-read-only"]) }),
  generation: z.object({ device: z.string(), inode: z.string() }),
  files: z.array(z.object({ path: z.string(), kind: z.enum(["symlink", "clone", "missing"]),
    device: z.string().optional(), inode: z.string().optional() })).max(100_000),
});

async function readLayoutReceipt(generation: string) {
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

/** Recover old layout coverage using metadata and symlinks, never media reads. */
export async function readTvCrossSeedLayoutCoverage(managedRoot: string, clientId: string,
  locationJson: string, active: () => void): Promise<string[]> {
  const location = z.object({ rootId: z.literal("tv"), relativePath: z.string() }).parse(JSON.parse(locationJson));
  const planId = /^reuse\/\.podible-reuse-([a-f0-9]{64})-[a-f0-9-]{36}\/data$/.exec(location.relativePath)?.[1];
  if (!planId) throw new Error("Not a registered reuse generation");
  const downloads = path.join(path.resolve(managedRoot), "downloads"), objects = path.join(path.resolve(managedRoot), "objects");
  const root = await captureReuseRoot({ rootPath: path.join(downloads, "reuse"), markerName: ".podible-reuse-root.json", ownerId: clientId });
  const data = path.join(downloads, location.relativePath), generation = path.dirname(data);
  if (await fs.realpath(data) !== data) throw new Error("Reuse generation traverses a symlink");
  const stat = await fs.lstat(generation, { bigint: true }), receipt = await readLayoutReceipt(generation);
  if (!stat.isDirectory() || receipt.planId !== planId ||
    receipt.generation.device !== String(stat.dev) || receipt.generation.inode !== String(stat.ino) ||
    receipt.definitionDigest !== reuseDigest({ id: planId, root, capabilities: receipt.capabilities }))
    throw new Error("Reuse generation ownership changed");
  const paths = new Set<string>();
  for (const file of receipt.files) {
    active();
    if (file.kind !== "symlink") continue;
    assertReusePath(file.path);
    const leaf = path.join(data, file.path), parent = path.dirname(leaf);
    try {
      if (await fs.realpath(parent) !== parent) continue;
      const target = path.resolve(parent, await fs.readlink(leaf));
      if (!target.startsWith(objects + path.sep) || await fs.realpath(target) !== target || !(await fs.lstat(target)).isFile()) continue;
      paths.add(path.relative(objects, target));
    } catch (error) {
      if (!["ENOENT", "EINVAL", "ENOTDIR"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
    }
  }
  return [...paths].sort();
}

export async function reconcileTvCrossSeedCoverage(ctx: WorkerContext) {
  if (!ownsMaintenance(ctx)) throw new Error("Coverage repair requires durable execution");
  const active = () => assertWorkerActive(ctx);
  const cursor = ctx.repo.getJsonState<string>(coverageCursorKey) ?? "";
  const limit = 10, candidates = ctx.repo.crossSeed.tvLayoutCoverageCandidates(cursor, limit);
  for (const candidate of candidates) {
    active();
    if (ctx.repo.crossSeed.registrationOwner({ clientId: candidate.clientId, nativeId: candidate.nativeId }) !== candidate.operationId) continue;
    const root = ctx.getSettings().tv.managedRoot;
    try {
      const paths = await readTvCrossSeedLayoutCoverage(root, candidate.clientId, candidate.locationJson, active);
      active();
      if (ctx.getSettings().tv.managedRoot === root) ctx.repo.crossSeed.recordTvLayoutCoverage(candidate, paths);
    } catch {
      active(); // Missing or invalid layouts are not evidence.
    }
  }
  const next = candidates.length === limit ? candidates.at(-1)!.operationId : "";
  if (next !== cursor) { active(); ctx.repo.setJsonState(coverageCursorKey, next); }
}

/** Opens only ownership metadata and stats. Never hashes or reads media payloads. */
export async function validateSeedLayout(ctx: WorkerContext, registration: OptimisticRegistration) {
  const receipt = ctx.repo.crossSeed.receipt(registration.operationId)!;
  const settings = ctx.getSettings(), scope = receipt.command.scope;
  const expectedRoot = formatJobs[scope.media].rootId;
  const profile = managedRoots[expectedRoot], configured = profile.storageRoot(settings);
  const managed = await fs.realpath(configured);
  if (profile.layout === "objects" && managed !== path.resolve(configured))
    throw new Error("Reuse storage root traverses a symlink");
  const { downloadRoot: downloads } = managedPaths(expectedRoot, managed);
  return verifySeedLayout(ctx,registration,expectedRoot,downloads);
}

export async function verifySeedLayout(ctx:WorkerContext, registration:Pick<OptimisticRegistration,"ref"|"location"|"planId"|"plan">,
  expectedRoot:string, downloads:string) {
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
    assertWorkerActive(ctx);
    if (!file.source || file.size !== file.source.size) throw new Error("Optimistic member is not fully mapped");
    const current = await captureReuseFile({ root: file.source.root, sourceId: file.source.id, sourcePath: file.source.path,
      sourceTorrentId: file.source.sourceTorrentId, sha256: file.source.identity.sha256, hash: false });
    if (reuseDigest(current) !== reuseDigest(file.source)) throw new Error("Optimistic source identity changed");
    const leaf = path.resolve(data, file.candidatePath);
    if (!leaf.startsWith(data + path.sep) || await fs.realpath(path.dirname(leaf)) !== path.dirname(leaf))
      throw new Error("Optimistic member left its captured source");
    const recorded = layout.files[index], output = await fs.lstat(leaf, { bigint: true });
    if (recorded.path !== file.candidatePath) throw new Error("Optimistic member receipt changed");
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

function boundSeedClient(ctx:WorkerContext, services:ItemServices, ref:Transfer, plan:OptimisticRegistration) {
  const files = ctx.repo.itemJobs.registrationFiles(ref.id);
  let seen:Registration | undefined;
  const validate = (row:Registration) => {
    assertWorkerActive(ctx);
    registrationIdentity(row,ref,true);
    if (!sameFiles(row.files,files) || row.location.rootId !== plan.location.rootId ||
        row.location.relativePath !== plan.location.relativePath || !row.registrationDigest ||
        !ctx.repo.crossSeed.ownsOptimisticRegistration(plan.operationId))
      throw Error("Seed ownership or layout changed");
  };
  const control = (action:Parameters<ItemServices["controlSeed"]>[1]) => {
    const prior = seen;
    if (!prior) throw Error("Missing seed observation");
    return controlObservedSeed(services,prior,action,validate);
  };
  return {
    id:services.client.id, capabilities:{readOnlySeeding:true,optimisticSeeding:true},
    async inspect() {
      const row = await services.client.inspect(ref);
      validate(row);
      if (seen && seen.registrationDigest !== row.registrationDigest) throw Error("Seed changed during control");
      return seen = row;
    },
    quiesce:() => control("pause"),
    removeRecord:() => control("reject-mismatch"),
  };
}

/** Scheduled stewardship invokes this after completed acquisition jobs have left execution. */
export async function processOptimisticCrossSeeds(ctx: WorkerContext, adapters: CrossSeedMonitorAdapters = {}): Promise<void> {
  if (!ownsMaintenance(ctx)) throw new Error("Optimistic monitoring requires durable execution");
  const cursor = ctx.repo.getJsonState<string>(cursorKey) ?? "";
  const batch = ctx.repo.crossSeed.optimisticRegistrations(25, cursor);
  for (const registration of batch) {
    await withRegistrationLock(
      { clientId: registration.ref.clientId, infoHash: registration.ref.nativeId }, async () => {
        const active = () => assertWorkerActive(ctx);
        active();
        const current = ctx.repo.crossSeed.optimisticRegistration(registration.operationId);
        const receipt = ctx.repo.crossSeed.seedReceipt(registration.operationId);
        if (!current || !receipt) return;
        const status = ctx.repo.getJobStatus(receipt.jobId);
        if (("scope" in receipt.command ? status === "queued" || status === "running" : status !== "succeeded") ||
          !ctx.repo.crossSeed.ownsOptimisticRegistration(registration.operationId)) return;
        try {
          const services = ctx.itemServices;
          const layout = () => {
            if ("scope" in receipt.command) return validateSeedLayout(ctx,current);
            if (!services) throw Error("Seed client not configured");
            return verifySeedLayout(ctx,current,"items",services.storage.downloadRoot);
          };
          const downloads = await layout();
          const client = "scope" in receipt.command
            ? await (adapters.client?.(receipt.command.scope) ?? managedClient(formatJobs[receipt.command.scope.media].rootId,downloads))
            : boundSeedClient(ctx,services!,{...current.ref,id:receipt.command.transferId},current);
          if (client.id !== current.ref.clientId || !client.capabilities.optimisticSeeding || !client.capabilities.readOnlySeeding)
            throw new Error("Optimistic engine identity or capability changed");
          await seedControls(client, ctx.repo.crossSeed, current, active)
            .reconcileMismatch(layout, undefined, () => {
              const torrent = ctx.repo.reuseTorrent(current.ref);
              return !torrent || ctx.repo.releaseHealth.isOfferBlocked({ key: torrent.offer_key, infoHash: torrent.native_id }) ||
                current.plan.files.some(({ source }) => source && ctx.repo.releaseHealth.isContentFileBlocked(source.id, source.sourceTorrentId));
            });
        } catch {
          active(); workerLog(ctx, `[cross-seed-monitor] operation=${registration.operationId} retained for ownership/layout/removal reconciliation`);
        }
      });
  }
  assertWorkerActive(ctx);
  ctx.repo.setJsonState(cursorKey, batch.length === 25 ? batch.at(-1)!.operationId : "");
}
