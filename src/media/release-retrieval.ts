import type { MetainfoFetcher, ReleaseOffer } from "./offers";
import { MetainfoHttpError } from "./metainfo-client";
import { inspectMetainfo } from "./metainfo";

function sameRelease(a: ReleaseOffer, b: ReleaseOffer) {
  return a.inboxId === b.inboxId && a.key === b.key && a.provider === b.provider && a.infoHash === b.infoHash &&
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

// A restored search result may have an expired download URL. Refresh at
// most once, without substituting a new release or retrying a credential error.
export async function fetchRetainedMetainfo(check: () => void, offer: ReleaseOffer, fetch: MetainfoFetcher,
  refresh?: () => Promise<readonly ReleaseOffer[]>) {
  try { return await fetch(offer); }
  catch (error) {
    if (!refresh || !(error instanceof MetainfoHttpError) || ![404, 410].includes(error.status)) throw error;
    check();
    const fresh = (await refresh()).find(o => sameRelease(offer,o) && o.url !== offer.url);
    check();
    if (!fresh) throw error;
    return fetch(retainedRelease(offer,fresh));
  }
}
