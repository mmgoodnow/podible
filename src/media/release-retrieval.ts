import type { WorkerContext } from "../worker/context";
import { providerStep } from "../worker/provider-step";
import { refreshFeedOffer } from "./feed-offers";
import type { MetainfoFetcher, ReleaseOffer, ReleaseSearch } from "./offers";
import { MetainfoHttpError } from "./metainfo-client";
import { inspectMetainfo } from "./metainfo";
import type { DownloadLocation } from "./torrent-client";
import type { RegistrationCache } from "../db/registration-cache";

// Refresh inside each attempt, never outside a durable wait. Only checkpoint
// the descriptor, not an expiring URL or credentials from the refreshed offer.
export async function retrieveRelease(offer: ReleaseOffer, refresh: () => ReleaseOffer, fetch: MetainfoFetcher) {
  const current = refresh();
  if (current.key !== offer.key) throw new Error("Release changed identity");
  return Buffer.from(await fetch(current)).toString("base64");
}

export function readRelease(encoded: string | Uint8Array, expected?: string | null) {
  const metainfo = typeof encoded === "string" ? Buffer.from(encoded, "base64") : encoded;
  return { metainfo, metadata: inspectMetainfo(metainfo, expected) };
}

export async function downloadDescriptor(
  ctx: Pick<WorkerContext, "repo" | "execution" | "assertOperationActive" | "deferProvider">,
  media: "movie" | "tv", prefix: string,
  release: { offer: ReleaseOffer; restored?: boolean } | { cache: Parameters<RegistrationCache["resolve"]>[0];
    location: DownloadLocation; offer: Pick<ReleaseOffer, "provider" | "key" | "inboxId"> },
  fetch: MetainfoFetcher,
  rediscover?: () => Promise<ReleaseSearch>,
) {
  if ("cache" in release) {
    return readRelease(ctx.repo.registrationCache.resolve(release.cache, release.offer.provider), release.cache.infoHash);
  }
  const { offer } = release;
  const bytes = await providerStep(ctx, `${prefix}:metainfo`, async () => {
    try {
      return await retrieveRelease(offer, () => refreshFeedOffer(ctx.repo, media, offer), fetch);
    } catch (error) {
      // Only the transport URL can change. Never substitute another release
      // or mistake a rate limit for an expired link.
      if (!release.restored || !rediscover || offer.inboxId !== undefined ||
          !(error instanceof MetainfoHttpError) || ![403, 404, 410].includes(error.status)) throw error;
      ctx.assertOperationActive?.();
      const { offers } = await rediscover();
      const fresh = offers.find(o => o.key === offer.key && o.provider === offer.provider &&
        o.infoHash === offer.infoHash && o.sizeBytes === offer.sizeBytes && o.title === offer.title && o.url !== offer.url);
      if (!fresh) throw error;
      ctx.assertOperationActive?.();
      return retrieveRelease(offer, () => ({...offer, url:fresh.url}), fetch);
    }
  });
  return readRelease(bytes);
}
