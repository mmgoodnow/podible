import type { LibraryStore } from "../db/library-store";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { TorrentRecordsRepo } from "../db/torrent-records";
import type { CrossSeedRepo } from "./cross-seed-state";
import { reuseDigest } from "@podible/application/reuse-digest";
import { validateSeedLayout, verifySeedLayout, type MissingLink } from "./seed-layout-evidence";
import { controlTransfer, seedControls } from "./transfer-controls";
import { seedBlocked } from "./reuse-policy";
import type { TorrentClient, TorrentRef, TorrentSnapshot, TorrentGuard } from "./torrent-client";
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
  repair: {
    pending(revision:string):string;
    authorize(revision:string,restore:()=>void):void;
    save(revision:string,phase:""|"requested"|"checking"):void;
  };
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
    const layout = async (missing?:MissingLink[]) => {
      if ("rootId" in source) {
        const {downloadRoot}=await storagePaths(ctx.roots(),source.rootId);
        return verifySeedLayout({assertOperationActive:active},current,source.rootId,downloadRoot,missing);
      }
      if ("scope" in source) return validateSeedLayout({ assertOperationActive: active, getSettings: ctx.roots,
        repo: { crossSeed: { receipt: crossSeed.receipt } } }, current,missing);
      if (!ctx.itemDownloads) throw Error("Seed client not configured");
      return verifySeedLayout({ assertOperationActive: active }, current, "items", ctx.itemDownloads,missing);
    };
    const missing:MissingLink[]=[];
    const downloads = await layout(missing);
    const client = await ctx.client("scope" in source ? source.scope : undefined, downloads, "rootId" in source ? source.rootId : undefined);
    const item = "transferId" in source ? {
      transfer: { ...current.ref, id: source.transferId }, files: ctx.registrationFiles(source.transferId),
    } : undefined;
    const blocked=()=>{
      const torrent = ctx.reuseTorrent(current.ref);
      return !torrent || torrent.native_id !== current.plan.candidate.identity.v1 ||
        seedBlocked({ releaseHealth: ctx.releaseHealth }, "scope" in source, torrent.offer_key, current.plan);
    };
    const controls=seedControls(client,crossSeed,current,active,()=>layout(),blocked,item);
    const revision=reuseDigest([current.planId,current.registrationDigest,current.ref,current.location]);
    const phase=ctx.repair.pending(revision);
    if (!missing.length && !phase) return await controls.reconcileMismatch();
    // The layout receipt is immutable. Restore only an absent symlink,
    // never overwrite a conflict or infer ownership from a matching name.
    if (!current.registrationDigest || current.status!=="monitoring" || !client.recheck || !client.resumeSeedOnly) return;
    const guard=(row:Awaited<ReturnType<typeof controls.read>>)=>{
      active();
      if (row.registrationDigest!==current.registrationDigest || !row.seedOnly || row.state==="downloading" ||
          row.downloadedEver!==0 || row.sizeBytes!==current.plan.summary.totalBytes ||
          blocked() || !crossSeed.ownsOptimisticRegistration(operationId) ||
          crossSeed.isIncompatible(current.ref.nativeId,current.planId)) throw Error("Unprotected seed repair");
    };
    await repairSeedView({client,ref:current.ref,repair:ctx.repair,revision,phase,guard,missing,layout,
      read:()=>controls.read(),mismatch:()=>controls.reconcileMismatch()});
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


// This is the same protected layout whether it was created before or
// after a download. No network or payload work runs in the writer.
export async function repairSeedView({client,ref,repair,revision,phase,guard,missing,layout,read,mismatch}:{
  client:Partial<Pick<TorrentClient,"quiesce"|"recheck"|"resumeSeedOnly">>;
  ref:TorrentRef;repair:SeedCheck["repair"];revision:string;phase:string;guard:TorrentGuard;
  missing:MissingLink[];layout(missing?:MissingLink[]):Promise<unknown>;read():Promise<TorrentSnapshot>;mismatch():Promise<unknown>;
}) {
  if (!client.quiesce || !client.recheck || !client.resumeSeedOnly) return;
  let row=await read();
  guard(row);
  if (row.state==="checking") return;
  if (row.integrityError && !missing.length) {
    repair.save(revision,"");
    await mismatch(); return;
  }
  if (missing.length) {
    await controlTransfer(client,"quiesce",ref,guard);
    row=await read();
    guard(row);
    if (row.state!=="inactive") return;
    const fresh:MissingLink[]=[];
    await layout(fresh);
    if (!fresh.length) return;
    // If the worker exits after installing the link, the next observation
    // must still obtain a piece check before it can resume seeding.
    repair.save(revision,"requested");
    repair.authorize(revision,()=>{
      guard(row);
      for (const link of fresh) link.restore();
    });
  }
  if (missing.length || phase==="requested") {
    await layout();
    await controlTransfer(client,"recheck",ref,guard);
    repair.save(revision,"checking");
    row=await read();
  }
  guard(row);
  if (row.state==="checking") return;
  if (row.integrityError) {
    repair.save(revision,"");
    await mismatch(); return;
  }
  const verified=(seen:typeof row)=>{
    guard(seen);
    if (!seen.complete || seen.verifiedBytes!==seen.sizeBytes || seen.uncheckedBytes!==0 ||
        seen.integrityError || seen.errorKind==="storage" || seen.errorKind==="unknown")
      throw Error("Missing client proof after seed repair");
  };
  await layout();
  verified(row);
  if (row.state==="inactive") await controlTransfer(client,"resumeSeedOnly",ref,verified);
  const after=await read();
  verified(after);
  if (after.state==="seeding") repair.save(revision,"");
}
