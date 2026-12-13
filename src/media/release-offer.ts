import { z } from "zod";
import { createHash } from "node:crypto";
import { releaseIdentity, type SearchResult } from "./indexer-gateway";
import { AUTOBRR_ID_PREFIX } from "./autobrr";

export const releaseOfferSchema = z.object({
  key: z.string().min(1), title: z.string().min(1), provider: z.string(),
  sizeBytes: z.number().nonnegative().nullable(), seeders: z.number().nullable(),
  url: z.url().refine(value => ["http:", "https:"].includes(new URL(value).protocol)),
  infoHash: z.string().nullable(), attributes: z.record(z.string(), z.unknown()),
  inboxId: z.number().int().positive().optional(),
});
export type ReleaseOffer = z.infer<typeof releaseOfferSchema>;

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
