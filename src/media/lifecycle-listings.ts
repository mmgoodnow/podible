import { createHash } from "node:crypto";
import type { Discovery, Listing } from "@podible/engine/values/evidence";
import type { ReleaseOffer } from "./release-offer";

export type FeedOffer = ReleaseOffer & {
  inboxId: number; endpoint: string; firstSeenAt: string; via: "push" | "rss";
};

export function feedOrigin(offer: FeedOffer): Extract<Discovery, { via: "feed" }> {
  return { via: "feed", transport: offer.via, endpoint: offer.endpoint,
    entry: String(offer.inboxId), firstSeenAt: offer.firstSeenAt };
}

// Both routing and acquisition must describe a release identically. The
// provider key includes the source ID and advertised hash. A renewed URL
// or an additional delivery is provenance, not another release revision.
export function listing(offer: ReleaseOffer, foundBy: Listing["foundBy"]): Listing {
  const { key, title, sizeBytes } = offer;
  const revision = createHash("sha256").update(JSON.stringify([key, title, sizeBytes])).digest("hex");
  return { id: key, revision, title, labels: [], ...(sizeBytes !== null && { bytes: sizeBytes }), foundBy };
}
