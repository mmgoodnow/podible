import type { BooksRepo } from "../repo";
import { releaseOfferFromResult, type ReleaseOffer } from "./release-offer";

type Inbox = Pick<BooksRepo, "releaseInbox">;

/** Resolve expiring URLs at the point of use, including after a durable wait. */
export function refreshFeedOffers(repo: Inbox, media: "movie" | "tv", offers: ReleaseOffer[]) {
  const ids = offers.flatMap(offer => offer.inboxId ?? []);
  const inbox = new Map((ids.length ? repo.releaseInbox.entries(ids) : []).map(entry => [entry.id, entry]));
  return offers.map(offer => {
    if (offer.inboxId === undefined) return offer;
    const entry = inbox.get(offer.inboxId);
    const label = media === "movie" ? "Movie" : "TV";
    if (!entry || entry.result.mediaType !== media) throw new Error(label + " RSS candidate is missing from the inbox");
    const fresh = releaseOfferFromResult(entry.result);
    if (fresh.key !== offer.key) throw new Error(label + " RSS candidate changed its immutable identity");
    return { ...fresh, inboxId: entry.id };
  });
}

export function refreshFeedOffer(repo: Inbox, media: "movie" | "tv", offer: ReleaseOffer) {
  return refreshFeedOffers(repo, media, [offer])[0]!;
}
