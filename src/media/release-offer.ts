import type { ReleaseOffer } from "@podible/application/release-offer";
import { createHash } from "node:crypto";
import { releaseIdentity, type SearchResult } from "./indexer-gateway";
import { AUTOBRR_ID_PREFIX } from "./autobrr";

export { releaseOfferSchema, type ReleaseOffer } from "@podible/application/release-offer";

/** Stable server-owned offer identity, independent of the acquisition's media type. */
export function releaseOfferFromResult(result: SearchResult<string>): ReleaseOffer {
  return {
    key: createHash("sha256").update(JSON.stringify([releaseIdentity(result), result.infoHash, result.sizeBytes, result.title])).digest("hex"),
    title: result.title, provider: result.provider, sizeBytes: result.sizeBytes,
    seeders: result.seeders, url: result.url, infoHash: result.infoHash,
    attributes: result.guid?.startsWith(AUTOBRR_ID_PREFIX)
      ? { ...result.raw, guid: result.guid }
      : result.raw,
  };
}
