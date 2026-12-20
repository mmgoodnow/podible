import { log, type LogSink } from "@podible/application/capabilities";
import { ownsMaintenance, type Maintenance, type Stores, type Settings } from "../runtime/capabilities";
import path from "node:path";
import { promises as fs } from "node:fs";
import { z } from "zod";
import { managedClient } from "./managed-transmission";
import { formatJobs } from "@podible/application/formats";
import { readLayoutReceipt, validateSeedLayout, verifySeedLayout } from "./seed-layout-evidence";
import { seedControls } from "./transfer-controls";
import { seedBlocked } from "./reuse-policy";
import type { TorrentClient } from "./torrent-client";
import type { CrossSeedScope } from "./cross-seed-state";
import { captureReuseRoot } from "./reuse-layout";
import { assertReusePath } from "./reuse-plan";
import { reuseDigest } from "@podible/application/reuse-digest";
import { withRegistrationLock } from "./torrent-use";

const cursorKey = "cross-seed:optimistic-monitor-cursor";
const coverageCursorKey = "cross-seed:tv-layout-coverage-cursor";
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

export async function reconcileTvCrossSeedCoverage(ctx: Stores<"crossSeed" | "getJsonState" | "setJsonState"> & Settings<"tv"> & Maintenance) {
  if (!ownsMaintenance(ctx)) throw new Error("Coverage repair requires durable execution");
  const active = ctx.assertOperationActive;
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

export type SeedMonitor = Stores<"getJsonState" | "setJsonState" | "crossSeed" | "getJobStatus" |
  "itemJobs" | "reuseTorrent" | "releaseHealth"> & Settings & LogSink & Maintenance & {
  itemServices?: Pick<import("./item-family").ItemServices, "client" | "storage">;
};

/** Scheduled stewardship invokes this after completed acquisition jobs have left execution. */
export async function processOptimisticCrossSeeds(ctx: SeedMonitor, adapters: CrossSeedMonitorAdapters = {}): Promise<void> {
  if (!ownsMaintenance(ctx)) throw new Error("Optimistic monitoring requires durable execution");
  const active = ctx.assertOperationActive;
  const cursor = ctx.repo.getJsonState<string>(cursorKey) ?? "";
  const batch = ctx.repo.crossSeed.optimisticRegistrations(25, cursor);
  for (const registration of batch) {
    await withRegistrationLock(
      { clientId: registration.ref.clientId, infoHash: registration.ref.nativeId }, async () => {
        active();
        const current = ctx.repo.crossSeed.optimisticRegistration(registration.operationId);
        const receipt = ctx.repo.crossSeed.seedReceipt(registration.operationId);
        if (!current || !receipt) return;
        const status = ctx.repo.getJobStatus(receipt.jobId);
        if (status === "queued" || status === "running" ||
          !ctx.repo.crossSeed.ownsOptimisticRegistration(registration.operationId)) return;
        try {
          const services = ctx.itemServices;
          const layout = () => {
            if ("scope" in receipt.command) return validateSeedLayout(ctx,current);
            if (!services) throw Error("Seed client not configured");
            return verifySeedLayout(ctx,current,"items",services.storage.downloadRoot);
          };
          const downloads = await layout();
          const {command} = receipt;
          const client = "scope" in command
            ? await (adapters.client?.(command.scope) ?? managedClient(formatJobs[command.scope.media].rootId,downloads))
            : services!.client;
          const item = "offer" in command ? {
            transfer:{...current.ref,id:command.offer.transfer.id},files:ctx.repo.itemJobs.registrationFiles(command.offer.transfer.id),
          } : undefined;
          await seedControls(client,ctx.repo.crossSeed,current,active,layout,() => {
            const torrent = ctx.repo.reuseTorrent(current.ref);
            return !torrent || torrent.native_id !== current.plan.candidate.identity.v1 ||
              seedBlocked(ctx.repo,"scope" in command,torrent.offer_key,current.plan);
          },item).reconcileMismatch();
        } catch {
          active(); log(ctx, `[cross-seed-monitor] operation=${registration.operationId} retained for ownership/layout/removal reconciliation`);
        }
      });
  }
  active();
  ctx.repo.setJsonState(cursorKey, batch.length === 25 ? batch.at(-1)!.operationId : "");
}
