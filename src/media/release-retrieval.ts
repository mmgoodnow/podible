import type { RegistrationCache, RegistrationCacheRef } from "../db/registration-cache";
import { providerStep, type ProviderContext } from "@podible/application/providers";
import { refreshFeedOffer } from "./feed-offers";
import type { MetainfoFetcher, ReleaseOffer, ReleaseSearch } from "./offers";
import { MetainfoHttpError } from "./metainfo-client";
import { inspectMetainfo } from "./metainfo";
import type { DownloadLocation } from "./torrent-client";

function sameRelease(a: ReleaseOffer, b: ReleaseOffer) {
  return a.key === b.key && a.provider === b.provider && a.infoHash === b.infoHash &&
    a.sizeBytes === b.sizeBytes && a.title === b.title;
}

// A retained listing can rotate its URL, not the reviewed identity or tracker attributes.
export function retainedRelease(offer: ReleaseOffer, current: ReleaseOffer) {
  if (!sameRelease(offer, current)) throw new Error("Release changed identity");
  return { ...offer, url: current.url };
}

export function readRelease(metainfo: Uint8Array, expected?: string | null) {
  return { metainfo, metadata: inspectMetainfo(metainfo, expected) };
}

export async function downloadDescriptor(
  ctx: ProviderContext & { repo: Parameters<typeof refreshFeedOffer>[0] & {
    registrationCache: Pick<RegistrationCache<ReturnType<typeof inspectMetainfo>>, "resolve">;
  } },
  media: "movie" | "tv",
  release: { offer: ReleaseOffer; restored?: boolean } | { cache: RegistrationCacheRef;
    location: DownloadLocation; offer: Pick<ReleaseOffer, "provider" | "key" | "inboxId"> },
  fetch: MetainfoFetcher,
  rediscover?: () => Promise<ReleaseSearch>,
) {
  if ("cache" in release) {
    return readRelease(ctx.repo.registrationCache.resolve(release.cache, release.offer.provider), release.cache.infoHash);
  }
  const { offer } = release;
  const bytes = await providerStep(ctx, async () => {
    try {
      return await fetch(retainedRelease(offer, refreshFeedOffer(ctx.repo, media, offer)));
    } catch (error) {
      // Only the transport URL can change. Never substitute another release
      // or mistake a rate limit for an expired link.
      if (!release.restored || !rediscover || offer.inboxId !== undefined ||
          !(error instanceof MetainfoHttpError) || ![403, 404, 410].includes(error.status)) throw error;
      ctx.assertOperationActive?.();
      const { offers } = await rediscover();
      const fresh = offers.find(o => sameRelease(offer, o) && o.url !== offer.url);
      if (!fresh) throw error;
      ctx.assertOperationActive?.();
      return fetch(retainedRelease(offer, fresh));
    }
  });
  return readRelease(bytes, offer.infoHash);
}
