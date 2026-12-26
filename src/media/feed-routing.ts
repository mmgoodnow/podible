import type { FeedEntry } from "./feed-identity";
import type { LibraryFormat } from "@podible/application/formats";

export type Listing = FeedEntry & {
  result: { mediaType: LibraryFormat; sizeBytes: number | null; seeders: number | null; infoHash: string | null };
};

export type FeedOffer = {
  inboxId: number; key: string; title: string; provider: string; sizeBytes: number | null;
  seeders: number | null; attributes: Record<string, unknown>;
};
