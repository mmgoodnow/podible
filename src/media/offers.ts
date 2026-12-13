import { fetchAutobrrTorrentBytes, fetchTorrentBytes } from "./metainfo-client";
export { MetainfoHttpError, ReleaseIndexerError } from "./metainfo-client";
import { inspectMetainfo } from "./metainfo";
import type { BooksRepo } from "../repo";
import { getOrFetchCachedTorrentBytes } from "../library/torrent-cache";
import { AUTOBRR_ID_PREFIX } from "./autobrr";
import type { TrafficPurpose } from "./indexer-traffic";
import type { ReleaseOffer } from "./release-offer";
export { releaseOfferFromResult, type ReleaseOffer } from "./release-offer";
export type MetainfoFetcher = (offer: ReleaseOffer, purpose?: Exclude<TrafficPurpose, "search">) => Promise<Uint8Array>;
export type ReleaseSearch = {
  offers: ReleaseOffer[];
  warnings: string[];
  deferred?: { provider: string; retryAt: string }[];
};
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

export async function cachedReleaseMetainfo(repo: BooksRepo, offer: ReleaseOffer, purpose: TrafficPurpose): Promise<Uint8Array> {
  const providerGuid = offerGuid(offer);
  return (await getOrFetchCachedTorrentBytes(repo, { provider: offer.provider, providerGuid, url: offer.url, infoHash: offer.infoHash }, {
    purpose,
    validate: bytes => validateMetainfo(bytes, offer.infoHash),
  })).bytes;
}
