import type { LibraryStore } from "../db/library-store";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { TorrentRecordsRepo } from "../db/torrent-records";
import type { CrossSeedRepo, CrossSeedScope } from "./cross-seed-state";
import { reuseDigest } from "@podible/application/reuse-digest";
import { validateSeedLayout, verifySeedLayout, type MissingLink } from "./seed-layout-evidence";
import { seedControls } from "./transfer-controls";
import { seedBlocked } from "./reuse-policy";
import type { TorrentClient, TorrentRef, TorrentSnapshot, TorrentGuard } from "./torrent-client";
import { storagePaths } from "./managed-storage";
import type { RootId } from "./managed-roots";

export type SeedClientAdapters = { client?: (scope: CrossSeedScope) => TorrentClient | Promise<TorrentClient> };

export type TransferView = {
  ref:TorrentRef; revision:string;
  client:Partial<Pick<TorrentClient,"quiesce"|"recheck"|"resumeSeedOnly">>;
  layout(missing?:MissingLink[]):Promise<unknown>;
  read():Promise<TorrentSnapshot>;
  identity:TorrentGuard;
  authorize:TorrentGuard;
  blocked():boolean;
  removing?:boolean;
  removeMismatch?():Promise<void>;
};

type SeedCheck = {
  active(): void;
  crossSeed: Pick<CrossSeedRepo, "optimisticRegistration" | "receipt" | "assertSeedBindings"> & Parameters<typeof seedControls>[1];
  receipt(): { jobId?: number; running?: boolean; source: { scope: CrossSeedScope } | { transferId: string } | { rootId:RootId } } | null;
  registrationFiles: ItemJobs["registrationFiles"];
  reuseTorrent(ref: { clientId: string; nativeId: string }): ReturnType<TorrentRecordsRepo["get"]>;
  getJobStatus: LibraryStore["getJobStatus"];
  releaseHealth: Parameters<typeof seedBlocked>[0]["releaseHealth"];
  roots: Parameters<typeof validateSeedLayout>[0]["getSettings"];
  itemDownloads?: string;
  client(scope: CrossSeedScope | undefined, downloads: string, rootId?:RootId): Promise<Parameters<typeof seedControls>[0]>;
};

// A reuse receipt proves the exact layout and may also authorize
// record-only removal. Scheduling and recovery are shared by all views.
export async function reuseView(ctx: SeedCheck, operationId: string):Promise<TransferView|undefined> {
  const { active, crossSeed } = ctx;
  active();
  const current = crossSeed.optimisticRegistration(operationId);
  const receipt = ctx.receipt();
  if (!current || !receipt) return;
  const status = receipt.jobId === undefined ? (receipt.running ? "running" : null) : ctx.getJobStatus(receipt.jobId);
  if (status === "queued" || status === "running" || !crossSeed.ownsOptimisticRegistration(operationId)) return;
  const { source } = receipt;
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
  const downloads=await layout([]);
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
  return {
    client,ref:current.ref,revision,layout,read:controls.observe,identity:controls.identity,blocked,
    removing:current.status==="removing",
    authorize(row) {
      crossSeed.assertSeedBindings(current);
      if (!current.registrationDigest || current.status!=="monitoring" || row.downloadedEver!==0 ||
          crossSeed.isIncompatible(current.ref.nativeId,current.planId)) throw Error("Unprotected seed repair");
    },
    async removeMismatch() {
      await controls.reconcileMismatch();
      if (crossSeed.optimisticRegistration(operationId)?.status!=="removed")
        throw Error("Removal not confirmed");
    },
  };
}
