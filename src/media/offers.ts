import type { SearchResult } from "./indexer-gateway";
import type { IndexerFailure } from "./indexer-errors";
import { ReleaseIndexerError, fetchAutobrrTorrentBytes, fetchTorrentBytes } from "./metainfo-client";
export { MetainfoHttpError, ReleaseIndexerError } from "./metainfo-client";
import { inspectMetainfo } from "./metainfo";
import type { BooksRepo } from "../repo";
import { getOrFetchCachedTorrentBytes, torrentCacheKeyFor } from "../library/torrent-cache";
import { AUTOBRR_ID_PREFIX } from "./autobrr";
import type { TrafficPurpose } from "./indexer-traffic";
import { releaseOfferFromResult, type ReleaseOffer } from "./release-offer";
export { releaseOfferFromResult, type ReleaseOffer } from "./release-offer";
export type MetainfoFetcher = (offer: ReleaseOffer, purpose?: Exclude<TrafficPurpose, "search">) => Promise<Uint8Array>;
export type ReleaseSearch = {
  offers: ReleaseOffer[];
  warnings: string[];
  deferred?: { provider: string; retryAt: string }[];
};

export function videoSearchResult(
  batch: { results: SearchResult<"movie" | "tv">[]; failures: IndexerFailure[] },
  sourceCount: number,
): ReleaseSearch {
  if (batch.failures.length === sourceCount ||
      (!batch.results.length && batch.failures.some(f => f.kind === "configuration"))) {
    const times = batch.failures.flatMap(f => f.retryAt === null ? [] : [f.retryAt]);
    throw new ReleaseIndexerError(
      batch.failures.map(f => f.message).join("; "),
      times.length ? Math.max(1000, Math.min(...times) - Date.now()) : 60_000,
      batch.failures.some(f => f.kind === "unavailable"),
    );
  }
  const offers = [...new Map(batch.results.map(result => {
    const offer = releaseOfferFromResult(result);
    return [offer.key, offer] as const;
  })).values()];
  const deferred = batch.failures.flatMap(f => f.retryAt === null ? [] : [{
    provider: f.provider, retryAt: new Date(f.retryAt).toISOString(),
  }]);
  return {
    offers,
    warnings: batch.failures.map(f => f.message),
    ...(deferred.length ? { deferred } : {}),
  };
}

function validateMetainfo(bytes: Uint8Array, advertisedHash: string | null) {
  const inspected = inspectMetainfo(bytes);
  if (advertisedHash && inspected.infoHash !== advertisedHash.toLowerCase())
    throw new Error(
      "Indexer metainfo hash does not match its advertised identity",
    );
}

export async function fetchReleaseMetainfo(offer: ReleaseOffer): Promise<Uint8Array> {
  const bytes = await (offerGuid(offer)?.startsWith(AUTOBRR_ID_PREFIX)
    ? fetchAutobrrTorrentBytes : fetchTorrentBytes)(offer.url);
  validateMetainfo(bytes, offer.infoHash);
  return bytes;
}

function offerGuid(offer: ReleaseOffer) {
  const guid = offer.attributes.guid;
  return typeof guid === "string" ? guid : guid && typeof guid === "object" && "#text" in guid && typeof guid["#text"] === "string"
    ? guid["#text"] : null;
}

export function registrationReference(repo: Pick<BooksRepo, "registrationCache">, offer: ReleaseOffer, torrentBytes: Uint8Array, infoHash: string) {
  const { provider, url } = offer;
  const providerGuid = offerGuid(offer);
  const key = torrentCacheKeyFor({ provider, providerGuid, url, infoHash });
  const ref = repo.registrationCache.locate(key, provider, infoHash);
  if (ref) return ref;
  // Injected clients and old checkpoints may not have populated the cache.
  // Never overwrite a newer release that reused the same provider GUID.
  const fallback = JSON.stringify(["registration", provider, infoHash]);
  repo.registrationCache.put({ key: fallback, provider, providerGuid, url, infoHash, torrentBytes });
  return repo.registrationCache.locate(fallback, provider, infoHash);
}

export async function cachedReleaseMetainfo(repo: BooksRepo, offer: ReleaseOffer, purpose: TrafficPurpose): Promise<Uint8Array> {
  const providerGuid = offerGuid(offer);
  return (await getOrFetchCachedTorrentBytes(repo, { provider: offer.provider, providerGuid, url: offer.url, infoHash: offer.infoHash }, {
    purpose,
    validate: bytes => validateMetainfo(bytes, offer.infoHash),
  })).bytes;
}
