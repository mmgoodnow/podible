import type { Access } from "../runtime/store-ports";
import type { FileRecord } from "@podible/engine/item";
import type { ItemServices } from "./item-family";
import path from "node:path";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import { managedClient } from "./managed-transmission";
import { formatJobs } from "@podible/application/formats";
import { managedRoots } from "./managed-roots";
import { canReuse, sourceBlocked } from "./reuse-policy";
import { storagePaths } from "./managed-storage";
import { adoptBookContent } from "../library/book-storage";
import { finalizedCanonicalObject } from "./canonical-download";
import { matchOffer, queueCrossSeed, assertCrossSeedDemand, crossSeedOffer, type ReuseQueue } from "./seed-queue";
export { queueCrossSeed, assertCrossSeedDemand, crossSeedOffer, type ReuseQueue };
import type { ReleaseOffer } from "./release-offer";
import { assertVideoStorage } from "../media/video-storage";
import type { TorrentClient } from "./torrent-client";
import { isBookCrossSeedScope,
  type CrossSeedCommand, type CrossSeedReceipt, type CrossSeedScope, type CrossSeedPolicy } from "./cross-seed-state";
import { planContentReuse, type ReuseCandidateManifest, type ReusePlan, type ReuseSourceFile } from "./reuse-plan";
import { captureReuseFile, captureReuseRoot, materializeReuseLayout, reuseCandidate } from "./reuse-layout";
import { selectedCopies } from "./selected-copies";
import { completedCanonicalReuseSources } from "./reuse-source-inventory";
import { effectCheckpoint } from "../runtime/execution-effects";

export type CrossSeedAdapters = {
  client?: (scope: CrossSeedScope) => TorrentClient;
  fetchMetainfo?: (offer: ReleaseOffer) => Promise<Uint8Array>;
  materialize?: typeof materializeReuseLayout;
  pollMs?: number;
  maxPolls?: number;
};
const root = (settings: AppSettings, scope: CrossSeedScope) =>
  path.resolve(managedRoots[formatJobs[scope.media].rootId].storageRoot(settings));
export const storageRoots = (settings: AppSettings, scope: CrossSeedScope) => storagePaths(settings, formatJobs[scope.media].rootId);
export const configuredClient = async (settings: AppSettings, scope: CrossSeedScope) => {
  const { rootId } = formatJobs[scope.media];
  return managedClient(rootId, (await storagePaths(settings, rootId)).downloadRoot);
};
export const configuration = (settings: AppSettings, scope: CrossSeedScope) => createHash("sha256")
  .update(JSON.stringify([root(settings, scope), settings.prowlarr, settings.torznab])).digest("hex");

const advertisedIdentity = (hash: string | null) => hash && /^[a-f0-9]{40}$/i.test(hash) ? hash.toLowerCase() : undefined;

type Match = { selectionCopyId: string; origin: "acquisition-search" }
  | { releaseId: number; origin: "rss" | "autobrr" }
  | { releaseId: number; origin: "backfill-history" | "backfill-search"; backfillId: string };

export function queueMatchedReuse(repo: ReuseQueue, scope: CrossSeedScope, matches: Match[]) {
  return repo.transaction(() => {
    if (!matches.length || !canReuse(repo, scope)) return [];
    const revision = repo.crossSeed.contentRevision(scope);
    return matches.map(match => {
      const source = "releaseId" in match ? { releaseId: match.releaseId } : { selectionCopyId: match.selectionCopyId };
      const offer = crossSeedOffer(repo, { scope, ...source });
      const rescan = "backfillId" in match ? match.backfillId : null;
      return matchOffer(repo,repo.crossSeed.attemptsForOffer(scope,offer.key,advertisedIdentity(offer.infoHash)),
        [scope.media,scope.targetId],offer.key,revision,match.origin,source.releaseId ?? offer.inboxId,rescan,
        operationId=>queueCrossSeed(repo,{operationId,scope,...source},match.origin,revision));
    });
  });
}

/** Called after canonical import, before Plex verification; each copy is independently recoverable. */
export function queueSelectedCrossSeeds(repo: ReuseQueue, scope: CrossSeedScope, acquisitionId: number, selectedKey: string) {
  return repo.transaction(() => queueMatchedReuse(repo, scope, selectedCopies(repo, scope, acquisitionId, selectedKey)
    .map(copy => ({ selectionCopyId: copy.id, origin: "acquisition-search" }))).map(row => row.receipt));
}

export { reuseCandidate } from "./reuse-layout";

/** Read a bounded pool of exact registered objects, not a synthetic season/torrent. */
type SeedSources = Parameters<typeof assertCrossSeedDemand>[0] & Access<"getJsonState" | "crossSeed" | "releaseHealth">;

export async function crossSeedPlan(repo: SeedSources, settings: AppSettings, command: CrossSeedCommand,
  bytes: Uint8Array): Promise<ReusePlan> {
  const candidate = reuseCandidate(bytes);
  return qualifySeed(repo,settings,command,candidate,command.policy);
}

export async function qualifySeed(repo: SeedSources,settings:AppSettings,inventory:CrossSeedCommand | ExactInventory,
  candidate:ReuseCandidateManifest,policy:CrossSeedPolicy,onInventoryFailure?:(error:unknown)=>never) {
  const sources = await availableSources(repo,settings,inventory,candidate,onInventoryFailure);
  return planContentReuse({candidate,sources,policy:{version:1,minReuseRatio:policy.minimumReuseRatio,
    maxExtraDownloadBytes:policy.maximumExtraBytes}});
}

export type ExactInventory = {storage:ItemServices["storage"]; files:FileRecord[]; checkCurrent():void};

async function availableSources(repo: SeedSources,settings:AppSettings,inventory:CrossSeedCommand | ExactInventory,
  candidate:ReuseCandidateManifest,onInventoryFailure?:(error:unknown)=>never) {
  const scope = "scope" in inventory ? inventory.scope : undefined;
  if (scope) assertCrossSeedDemand(repo,scope);
  const {contentRoot,downloadRoot} = "storage" in inventory ? inventory.storage : await storageRoots(settings,inventory.scope);
  if (scope && !isBookCrossSeedScope(scope)) await assertVideoStorage(repo, contentRoot);
  const ownedRoot = await captureReuseRoot({ rootPath: contentRoot, markerName: ".podible-content.json" });
  const sizes = [...new Set(candidate.files.map(file => file.size))];
  const sources = new Map<string, ReuseSourceFile>();
  try {
    const pages = "files" in inventory
      ? [inventory.files.map(({id,path,sizeBytes})=>({id,relative_path:path,size_bytes:sizeBytes}))]
      : repo.crossSeed.filePages(inventory.scope,sizes);
    for (const page of pages) {
      for (const file of page) {
        effectCheckpoint();
        if ("files" in inventory) inventory.checkCurrent();
        if (sourceBlocked(repo,!!scope,file.id)) continue;
        try {
          let sourcePath: string;
          if (!scope) sourcePath = file.relative_path;
          else if (isBookCrossSeedScope(scope)) {
            sourcePath = file.relative_path;
            const relative = path.relative(contentRoot, sourcePath);
            if (!path.isAbsolute(sourcePath) || path.resolve(sourcePath) !== sourcePath ||
              (!/^files\/[a-f0-9]{2}\/[a-f0-9]{64}\/content(?:\.[a-z0-9]{1,16})?$/.test(relative) &&
                !await finalizedCanonicalObject(contentRoot, sourcePath)))
              throw new Error("Reuse book source is not registered canonical content");
            // Verify existing ownership without entering the helper's adoption branch.
            if (await adoptBookContent(settings.libraryRoot, sourcePath) !== sourcePath)
              throw new Error("Reuse book source ownership changed");
          } else {
            z.string().uuid().parse(file.id);
            if (!file.relative_path.startsWith(`files/${file.id.slice(0, 2)}/${file.id}.`)) throw new Error("Reuse source is not in its registered UUID layout");
            sourcePath = path.resolve(contentRoot, file.relative_path);
          }
          const source = await captureReuseFile({ root: ownedRoot, sourceId: file.id, sourcePath });
          if (source.size === file.size_bytes) sources.set(scope ? source.path : source.id, source);
          else if (!scope) throw Error("Seed source changed size");
        } catch (error) {
          if (!scope || (error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        }
      }
    }
    if (!scope) return [...sources.values()];
    const completed = await completedCanonicalReuseSources({ repo, scope, root: ownedRoot, downloadRoot, sizes });
    for (const source of completed) if (!sources.has(source.path)) sources.set(source.path, source);
  } catch (error) {
    if (scope) onInventoryFailure?.(error);
    throw error;
  }
  return [...sources.values()];
}

