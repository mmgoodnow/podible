import type { FileRecord } from "@podible/engine/item";
import type { CrossSeedRepo } from "./cross-seed-state";
import path from "node:path";
import { createHash } from "node:crypto";
import { managedPath } from "./storage-paths";
import { readManagedObject } from "./managed-object";
import type { AppSettings } from "@podible/application/settings-schema";
import { managedClient } from "./managed-transmission";
import { formatJobs } from "@podible/application/formats";
import { managedRoots, type StorageRoots } from "./managed-roots";
import { storagePaths } from "./managed-storage";
import { adoptBookContent } from "../library/book-storage";
import { finalizedCanonicalObject } from "./canonical-download";
import type { ReleaseOffer } from "./release-offer";
import { assertVideoStorage } from "../media/video-storage";
import type { TorrentClient } from "./torrent-client";
import { isBookCrossSeedScope,
  type CrossSeedCommand, type CrossSeedScope, type CrossSeedPolicy } from "./cross-seed-state";
import { planContentReuse, type ReuseCandidateManifest, type ReusePlan, type ReuseSourceFile } from "./reuse-plan";
import { captureReuseFile, captureReuseRoot, materializeReuseLayout, reuseCandidate } from "./reuse-layout";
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
export const storageRoots = (settings: StorageRoots, scope: CrossSeedScope) => storagePaths(settings, formatJobs[scope.media].rootId);
export const configuredClient = async (settings: StorageRoots, scope: CrossSeedScope) => {
  const { rootId } = formatJobs[scope.media];
  return managedClient(rootId, (await storagePaths(settings, rootId)).downloadRoot);
};
export const configuration = (settings: AppSettings, scope: CrossSeedScope) => createHash("sha256")
  .update(JSON.stringify([root(settings, scope), settings.prowlarr, settings.torznab])).digest("hex");

export { reuseCandidate } from "./reuse-layout";

/** Read a bounded pool of exact registered objects, not a synthetic season/torrent. */
type SeedSources = Parameters<typeof assertVideoStorage>[0]
  & Parameters<typeof completedCanonicalReuseSources>[0]["repo"]
  & {crossSeed:Pick<CrossSeedRepo,"filePages">};

export async function crossSeedPlan(repo: SeedSources, settings: StorageRoots, command: CrossSeedCommand,
  bytes: Uint8Array): Promise<ReusePlan> {
  const candidate = reuseCandidate(bytes);
  return qualifySeed({repo,settings,scope:command.scope},candidate,command.policy);
}

type CatalogSources = {repo:SeedSources;settings:StorageRoots;scope:CrossSeedScope};

export async function qualifySeed(inventory:CatalogSources | ExactInventory,
  candidate:ReuseCandidateManifest,policy:CrossSeedPolicy,onInventoryFailure?:(error:unknown)=>never) {
  const sources = await availableSources(inventory,candidate,onInventoryFailure);
  return planContentReuse({candidate,sources,policy:{version:1,minReuseRatio:policy.minimumReuseRatio,
    maxExtraDownloadBytes:policy.maximumExtraBytes}});
}

type ExactInventory = {
  contentRoot:string;
  files:FileRecord[];
  checkCurrent():void;
  blocked(id:string):boolean;
};

async function availableSources(inventory:CatalogSources | ExactInventory,
  candidate:ReuseCandidateManifest,onInventoryFailure?:(error:unknown)=>never) {
  if ("files" in inventory) {
    const root = await captureReuseRoot({rootPath:inventory.contentRoot,markerName:".podible-content.json"});
    const sources = [];
    for (const {id,path,sizeBytes} of inventory.files) {
      effectCheckpoint();
      inventory.checkCurrent();
      if (inventory.blocked(id)) continue;
      const source = await captureReuseFile({root,sourceId:id,sourcePath:path});
      if (source.size !== sizeBytes) throw Error("Seed source changed size");
      sources.push(source);
    }
    return sources;
  }
  const {repo,scope,settings} = inventory;
  const {contentRoot,downloadRoot} = await storageRoots(settings,scope);
  if (!isBookCrossSeedScope(scope)) await assertVideoStorage(repo, contentRoot);
  const ownedRoot = await captureReuseRoot({ rootPath: contentRoot, markerName: ".podible-content.json" });
  const sizes = [...new Set(candidate.files.map(file => file.size))];
  const sources = new Map<string, ReuseSourceFile>();
  try {
    for (const page of repo.crossSeed.filePages(scope,sizes)) {
      for (const file of page) {
        effectCheckpoint();
        if (repo.releaseHealth.isContentFileBlocked(file.id)) continue;
        try {
          let sourcePath: string;
          if (isBookCrossSeedScope(scope)) {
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
            const extension = path.extname(file.relative_path);
            if (!extension || file.relative_path !== managedPath(file.id, extension))
              throw new Error("Reuse source is not in its registered layout");
            sourcePath = path.resolve(contentRoot, file.relative_path);
            if (file.id.length===64 && readManagedObject(contentRoot,sourcePath,
              {id:file.id,sizeBytes:file.size_bytes})?.presence!=="present") continue;
          }
          const source = await captureReuseFile({ root: ownedRoot, sourceId: file.id, sourcePath });
          if (source.size === file.size_bytes) sources.set(source.path, source);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        }
      }
    }
    const completed = await completedCanonicalReuseSources({ repo, scope, root: ownedRoot, downloadRoot, sizes });
    for (const source of completed) if (!sources.has(source.path)) sources.set(source.path, source);
  } catch (error) {
    onInventoryFailure?.(error);
    throw error;
  }
  return [...sources.values()];
}

