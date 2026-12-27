import type { LibraryStore } from "../db/library-store";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { TorrentRecordsRepo } from "../db/torrent-records";
import type { CrossSeedRepo } from "./cross-seed-state";
import { validateSeedLayout, verifySeedLayout } from "./seed-layout-evidence";
import { seedControls } from "./transfer-controls";
import { seedBlocked } from "./reuse-policy";
import type { TorrentClient } from "./torrent-client";
import type { CrossSeedScope } from "./cross-seed-state";
import { storagePaths } from "./managed-storage";
import type { RootId } from "./managed-roots";
import { withRegistrationLock } from "./torrent-use";

export type CrossSeedMonitorAdapters = { client?: (scope: CrossSeedScope) => TorrentClient | Promise<TorrentClient> };

type MonitorCursor = {
  active(): void;
  cursor(): string;
  saveCursor(next: string): void;
};

type SeedCheck = {
  active(): void;
  log(message: string): void;
  crossSeed: Pick<CrossSeedRepo, "optimisticRegistration" | "receipt"> & Parameters<typeof seedControls>[1];
  receipt(): { jobId?: number; running?: boolean; source: { scope: CrossSeedScope } | { transferId: string } | { rootId:RootId } } | null;
  registrationFiles: ItemJobs["registrationFiles"];
  reuseTorrent(ref: { clientId: string; nativeId: string }): ReturnType<TorrentRecordsRepo["get"]>;
  getJobStatus: LibraryStore["getJobStatus"];
  releaseHealth: Parameters<typeof seedBlocked>[0]["releaseHealth"];
  roots: Parameters<typeof validateSeedLayout>[0]["getSettings"];
  itemDownloads?: string;
  client(scope: CrossSeedScope | undefined, downloads: string, rootId?:RootId): Promise<Parameters<typeof seedControls>[0]>;
};

export async function checkOptimisticSeed(ctx: SeedCheck, operationId: string) {
  const { active, crossSeed } = ctx;
  active();
  const current = crossSeed.optimisticRegistration(operationId);
  const receipt = ctx.receipt();
  if (!current || !receipt) return;
  const status = receipt.jobId === undefined ? (receipt.running ? "running" : null) : ctx.getJobStatus(receipt.jobId);
  if (status === "queued" || status === "running" || !crossSeed.ownsOptimisticRegistration(operationId)) return;
  const { source } = receipt;
  try {
    const layout = async () => {
      if ("rootId" in source) {
        const {downloadRoot}=await storagePaths(ctx.roots(),source.rootId);
        return verifySeedLayout({assertOperationActive:active},current,source.rootId,downloadRoot);
      }
      if ("scope" in source) return validateSeedLayout({ assertOperationActive: active, getSettings: ctx.roots,
        repo: { crossSeed: { receipt: crossSeed.receipt } } }, current);
      if (!ctx.itemDownloads) throw Error("Seed client not configured");
      return verifySeedLayout({ assertOperationActive: active }, current, "items", ctx.itemDownloads);
    };
    const downloads = await layout();
    const client = await ctx.client("scope" in source ? source.scope : undefined, downloads, "rootId" in source ? source.rootId : undefined);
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
