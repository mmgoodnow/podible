import type { WorkerContext } from "../worker/context";
import { providerStep } from "../worker/provider-step";
import { refreshFeedOffer } from "./feed-offers";
import type { MetainfoFetcher, ReleaseOffer } from "./offers";
import { inspectMetainfo } from "./metainfo";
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
  release: { offer: ReleaseOffer } | { cache: Parameters<RegistrationCache["resolve"]>[0]; offer: Pick<ReleaseOffer, "provider"> },
  fetch: MetainfoFetcher,
) {
  if ("cache" in release) {
    return readRelease(ctx.repo.registrationCache.resolve(release.cache, release.offer.provider), release.cache.infoHash);
  }
  const { offer } = release;
  const bytes = await providerStep(ctx, `${prefix}:metainfo`, () =>
    retrieveRelease(offer, () => refreshFeedOffer(ctx.repo, media, offer), fetch));
  return readRelease(bytes);
}
