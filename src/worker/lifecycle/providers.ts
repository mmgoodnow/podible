import { lstatSync, realpathSync } from "node:fs";
import path from "node:path";
import { formatJobs, libraryFormats } from "@podible/application/formats";
import { IndexerSearchError } from "@podible/application/providers";
import type { AppSettings } from "@podible/application/settings-schema";
import { searchInventory } from "../../media/indexer-discovery";
import { managedRoots, type RootId } from "../../media/managed-roots";
import { managedPaths } from "../../media/managed-storage";
import { managedClient } from "../../media/managed-transmission";
import { fetchReleaseMetainfo, releaseOfferFromResult, type ReleaseOffer } from "../../media/offers";
import type { TorrentClient } from "../../media/torrent-client";

export interface Providers {
  client: Pick<TorrentClient, "id" | "inspect" | "ensureAdded" | "resume" | "resumeSeedOnly"> & Partial<Pick<TorrentClient,"recheck"|"capabilities"|"quiesce">>;
  rootId: RootId;
  root: string;
  contentRoot?: string;
  search(query: string): Promise<ReleaseOffer[]>;
  metainfo(offer: ReleaseOffer): Promise<Uint8Array>;
}

// The configured library itself may be a symlink. No managed child below it may redirect writes.
export function downloadLocation(settings: AppSettings, format: string) {
  const media = libraryFormats.find(key => key === (format === "audiobook" ? "audio" : format));
  if (!media) throw Error("Unsupported media format");
  const { rootId } = formatJobs[media];
  const configured = managedRoots[rootId].storageRoot(settings);
  if (!path.isAbsolute(configured) || /[\x00-\x1f\\]/.test(configured) || configured.split(path.sep).includes(".."))
    throw Error("Invalid managed storage root");
  const base = realpathSync(configured);
  if (!lstatSync(base).isDirectory() || path.dirname(base) === base ||
      (rootId !== "books" && base !== path.resolve(configured))) throw Error("Invalid managed storage root");
  const { downloadRoot: root, contentRoot } = managedPaths(rootId, base);
  let current = base;
  for (const component of path.relative(base, root).split(path.sep)) {
    current = path.join(current, component);
    const entry = lstatSync(current, { throwIfNoEntry: false });
    if (entry && !entry.isDirectory()) throw Error("Invalid managed download directory");
  }
  return { media, rootId, root, contentRoot };
}

export function providers(settings: AppSettings, format: string, transmissionDirectory?: string): Providers {
  const { media, rootId, root, contentRoot } = downloadLocation(settings, format);
  let client: Providers["client"] | undefined;
  return {
    get client() { return client ??= managedClient(rootId, root, transmissionDirectory); },
    rootId, root, contentRoot,
    async search(query) {
      if (!query.trim()) throw Error("Empty acquisition search");
      const { results, failures } = await searchInventory(settings, media, query);
      if (!results.length && failures.length) throw new IndexerSearchError(failures);
      return results.map(releaseOfferFromResult);
    },
    metainfo: fetchReleaseMetainfo,
  };
}
