import { lstatSync, realpathSync } from "node:fs";
import path from "node:path";
import { formatJobs, libraryFormats } from "@podible/application/formats";
import { IndexerSearchError, providerStep } from "@podible/application/providers";
import { OperationDeferred } from "@podible/operations/store";
import type { AppSettings } from "@podible/application/settings-schema";
import type { SearchOptions } from "../../media/indexer-gateway";
import { searchInventory } from "../../media/indexer-discovery";
import { managedRoots, type RootId } from "../../media/managed-roots";
import { managedPaths } from "../../media/managed-storage";
import { managedClient } from "../../media/managed-transmission";
import { deferredProviders, fetchReleaseMetainfo, releaseOfferFromResult, type ReleaseOffer, type ReleaseSearch } from "../../media/offers";
import type { TorrentClient } from "../../media/torrent-client";

// Only provider reads opt in to transport and indexer cooldowns. The
// scheduler owns the deadline and retries the same uncommitted action.
export type SearchHold = (turn: number) => { until: number; save(until: number): void };
export function providerRead<T>(check: () => void, read: () => Promise<T>, hold?: ReturnType<SearchHold>) {
  // A wake may deliver fresh listings while an indexer is cooling down.
  // Only a still-pending network read has to respect the original deadline.
  const remaining = (hold?.until ?? 0) - Date.now();
  if (remaining > 0) throw new OperationDeferred(remaining, { wakeable: true });
  return providerStep({
    assertOperationActive: check,
    deferProvider(delay) {
      hold?.save(Date.now() + delay);
      throw new OperationDeferred(delay, { wakeable: !!hold });
    },
  }, read);
}

export interface Providers {
  client: Pick<TorrentClient, "id" | "inspect" | "ensureAdded" | "resume" | "resumeSeedOnly"> & Partial<Pick<TorrentClient,"recheck"|"capabilities"|"quiesce"|"sealDownload"|"protectDownload">>;
  rootId: RootId;
  root: string;
  contentRoot?: string;
  search(query: string, provider?: string, options?: SearchOptions):
    Promise<Pick<ReleaseSearch,"offers"|"deferred"> & { matchedQueries?: Map<string,string> }>;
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
    async search(query, provider, options) {
      if (!query.trim()) throw Error("Empty acquisition search");
      const { results, failures } = await searchInventory(settings, media, query,
        provider === undefined ? options : {...options, provider, refresh: true });
      if (!results.length && failures.length) throw new IndexerSearchError(failures);
      const matchedQueries = new Map<string,string>();
      const offers = results.map(result=>{
        const offer = releaseOfferFromResult(result);
        if (result.matchedQuery) matchedQueries.set(offer.key,result.matchedQuery);
        return offer;
      });
      return {offers,matchedQueries,deferred:deferredProviders(failures)};
    },
    metainfo: fetchReleaseMetainfo,
  };
}
