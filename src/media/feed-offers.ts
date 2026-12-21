import type { ReleaseInboxRepo } from "./release-inbox";
import { releaseOfferFromResult, type ReleaseOffer } from "./release-offer";

type Inbox = { releaseInbox: Pick<ReleaseInboxRepo, "entries"> };

// Inbox queries return database order. Bind by ID, never by row position.
export function feedInventory<M extends string>(repo: Inbox, media:M, ids:number[]) {
  const entries = new Map((ids.length ? repo.releaseInbox.entries([...new Set(ids)]) : []).map(entry => [entry.id,entry.result]));
  return (id:number, key?:string) => {
    const result = entries.get(id);
    if (!result || result.mediaType !== media) throw new Error("RSS candidate is missing from the inbox");
    const offer = releaseOfferFromResult(result);
    if (key !== undefined && offer.key !== key) throw new Error("RSS candidate changed its immutable identity");
    return { result:{...result,mediaType:media}, offer:{...offer,inboxId:id} };
  };
}

/** Resolve expiring URLs at the point of use, including after a durable wait. */
export function refreshFeedOffers(repo: Inbox, media: "movie" | "tv", offers: ReleaseOffer[]) {
  const ids = offers.flatMap(offer => offer.inboxId ?? []);
  const lookup = feedInventory(repo,media,ids);
  return offers.map(offer => offer.inboxId === undefined ? offer : lookup(offer.inboxId,offer.key).offer);
}

export function refreshFeedOffer(repo: Inbox, media: "movie" | "tv", offer: ReleaseOffer) {
  return refreshFeedOffers(repo, media, [offer])[0]!;
}
