import type { RegistrationCache } from "../db/registration-cache";
import { INDEXER_RETRY_MS, nextProviderDelay } from "@podible/application/providers";
import type { SearchResult } from "./indexer-gateway";
import type { IndexerFailure } from "@podible/application/providers";
import { ReleaseIndexerError, fetchAutobrrTorrentBytes, fetchTorrentBytes } from "./metainfo-client";
export { MetainfoHttpError, ReleaseIndexerError } from "./metainfo-client";
import { inspectMetainfo } from "./metainfo";
import { getOrFetchCachedTorrentBytes } from "./torrent-cache";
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

export function deferredProviders(failures: readonly IndexerFailure[]) {
  return failures.flatMap(f => f.retryAt === null ? [] : [{
    provider: f.provider, retryAt: new Date(f.retryAt).toISOString(),
  }]);
}

export function videoSearchResult(
  batch: { results: SearchResult<"movie" | "tv">[]; failures: IndexerFailure[] },
  sourceCount: number,
): ReleaseSearch {
  if (batch.failures.length === sourceCount ||
      (!batch.results.length && batch.failures.some(f => f.kind === "configuration"))) {
    throw new ReleaseIndexerError(
      batch.failures.map(f => f.message).join("; "),
      nextProviderDelay(batch.failures) ?? INDEXER_RETRY_MS,
      batch.failures.some(f => f.kind === "unavailable"),
    );
  }
  const offers = [...new Map(batch.results.map(result => {
    const offer = releaseOfferFromResult(result);
    return [offer.key, offer] as const;
  })).values()];
  const deferred = deferredProviders(batch.failures);
  return {
    offers,
    warnings: batch.failures.map(f => f.message),
    ...(deferred.length ? { deferred } : {}),
  };
}

export async function fetchReleaseMetainfo(offer: ReleaseOffer): Promise<Uint8Array> {
  const bytes = await (offerGuid(offer)?.startsWith(AUTOBRR_ID_PREFIX)
    ? fetchAutobrrTorrentBytes : fetchTorrentBytes)(offer.url);
  inspectMetainfo(bytes, offer.infoHash);
  return bytes;
}

function offerGuid(offer: ReleaseOffer) {
  const guid = offer.attributes.guid;
  return typeof guid === "string" ? guid : guid && typeof guid === "object" && "#text" in guid && typeof guid["#text"] === "string"
    ? guid["#text"] : null;
}

type RegistrationLookup = {
  readonly registrationCache: Pick<RegistrationCache<ReturnType<typeof inspectMetainfo>>, "registration">;
};

export function registrationReference(repo: RegistrationLookup, offer: ReleaseOffer, torrentBytes: Uint8Array, infoHash: string) {
  const { provider, url } = offer;
  return repo.registrationCache.registration(provider,infoHash,{providerGuid:offerGuid(offer),url,torrentBytes});
}

export async function cachedReleaseMetainfo(repo: Parameters<typeof getOrFetchCachedTorrentBytes>[0], offer: ReleaseOffer, purpose: TrafficPurpose): Promise<Uint8Array> {
  const providerGuid = offerGuid(offer);
  return (await getOrFetchCachedTorrentBytes(repo, { provider: offer.provider, providerGuid, url: offer.url, infoHash: offer.infoHash }, {
    purpose,
    requireAdvertisedHash: true,
  })).bytes;
}
