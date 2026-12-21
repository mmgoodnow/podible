import type { JobStore } from "../db/job-store";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { TorrentRecordsRepo } from "../db/torrent-records";
import type { CrossSeedRepo } from "./cross-seed-state";
import path from "node:path";
import { promises as fs } from "node:fs";
import { z } from "zod";
import { readLayoutReceipt, validateSeedLayout, verifySeedLayout } from "./seed-layout-evidence";
import { seedControls } from "./transfer-controls";
import { seedBlocked } from "./reuse-policy";
import type { TorrentClient } from "./torrent-client";
import type { CrossSeedScope } from "./cross-seed-state";
import { captureReuseRoot } from "./reuse-layout";
import { assertReusePath } from "./reuse-plan";
import { reuseDigest } from "@podible/application/reuse-digest";
import { withRegistrationLock } from "./torrent-use";

export type CrossSeedMonitorAdapters = { client?: (scope: CrossSeedScope) => TorrentClient | Promise<TorrentClient> };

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

type MonitorCursor = {
  active(): void;
  cursor(): string;
  saveCursor(next: string): void;
};

export async function reconcileTvCrossSeedCoverage(ctx: MonitorCursor & {
  tvRoot(): string;
  crossSeed: Pick<CrossSeedRepo, "tvLayoutCoverageCandidates" | "registrationOwner" | "recordTvLayoutCoverage">;
}) {
  const { active } = ctx;
  active();
  const cursor = ctx.cursor();
  const limit = 10, candidates = ctx.crossSeed.tvLayoutCoverageCandidates(cursor, limit);
  for (const candidate of candidates) {
    active();
    if (ctx.crossSeed.registrationOwner({ clientId: candidate.clientId, nativeId: candidate.nativeId }) !== candidate.operationId) continue;
    const root = ctx.tvRoot();
    try {
      const paths = await readTvCrossSeedLayoutCoverage(root, candidate.clientId, candidate.locationJson, active);
      active();
      if (ctx.tvRoot() === root) ctx.crossSeed.recordTvLayoutCoverage(candidate, paths);
    } catch {
      active(); // Missing or invalid layouts are not evidence.
    }
  }
  const next = candidates.length === limit ? candidates.at(-1)!.operationId : "";
  if (next !== cursor) { active(); ctx.saveCursor(next); }
}

type SeedCheck = {
  active(): void;
  log(message: string): void;
  crossSeed: Pick<CrossSeedRepo, "optimisticRegistration" | "receipt"> & Parameters<typeof seedControls>[1];
  receipt(): { jobId: number; source: { scope: CrossSeedScope } | { transferId: string } } | null;
  registrationFiles: ItemJobs["registrationFiles"];
  reuseTorrent(ref: { clientId: string; nativeId: string }): ReturnType<TorrentRecordsRepo["get"]>;
  getJobStatus: JobStore["getJobStatus"];
  releaseHealth: Parameters<typeof seedBlocked>[0]["releaseHealth"];
  roots: Parameters<typeof validateSeedLayout>[0]["getSettings"];
  itemDownloads?: string;
  client(scope: CrossSeedScope | undefined, downloads: string): Promise<Parameters<typeof seedControls>[0]>;
};

export async function checkOptimisticSeed(ctx: SeedCheck, operationId: string) {
  const { active, crossSeed } = ctx;
  active();
  const current = crossSeed.optimisticRegistration(operationId);
  const receipt = ctx.receipt();
  if (!current || !receipt) return;
  const status = ctx.getJobStatus(receipt.jobId);
  if (status === "queued" || status === "running" || !crossSeed.ownsOptimisticRegistration(operationId)) return;
  const { source } = receipt;
  try {
    const layout = () => {
      if ("scope" in source) return validateSeedLayout({ assertOperationActive: active, getSettings: ctx.roots,
        repo: { crossSeed: { receipt: crossSeed.receipt } } }, current);
      if (!ctx.itemDownloads) throw Error("Seed client not configured");
      return verifySeedLayout({ assertOperationActive: active }, current, "items", ctx.itemDownloads);
    };
    const downloads = await layout();
    const client = await ctx.client("scope" in source ? source.scope : undefined, downloads);
    const item = "transferId" in source ? {
      transfer: { ...current.ref, id: source.transferId }, files: ctx.registrationFiles(source.transferId),
    } : undefined;
    await seedControls(client, crossSeed, current, active, layout, () => {
      const torrent = ctx.reuseTorrent(current.ref);
      return !torrent || torrent.native_id !== current.plan.candidate.identity.v1 ||
        seedBlocked({ releaseHealth: ctx.releaseHealth }, "scope" in source, torrent.offer_key, current.plan);
    }, item).reconcileMismatch();
  } catch {
    active();
    ctx.log(`[cross-seed-monitor] operation=${operationId} retained for ownership/layout/removal reconciliation`);
  }
}

export type SeedMonitor = MonitorCursor & {
  batch(cursor: string, limit: number): readonly {
    operationId: string; clientId: string; infoHash: string; check(): Promise<void>;
  }[];
};

/** Scheduled stewardship invokes this after completed acquisition jobs have left execution. */
export async function processOptimisticCrossSeeds(ctx: SeedMonitor): Promise<void> {
  ctx.active();
  const limit = 25, batch = ctx.batch(ctx.cursor(), limit);
  for (const { clientId, infoHash, check } of batch)
    await withRegistrationLock({ clientId, infoHash }, check);
  ctx.active();
  ctx.saveCursor(batch.length === limit ? batch.at(-1)!.operationId : "");
}
