import type { IdentityAdapter } from "../media/feed-identity";
import type { TvEntry, TvEpisode } from "./types";
import type { FeedOffer } from "../media/feed-routing";

export type TvFeedOffer = Pick<FeedOffer, "title" | "provider" | "sizeBytes" | "seeders"> & {
  attributes: { name: string; value: string }[];
};
export interface TvFeedTarget {
  targetId: number;
  entry: TvEntry;
  episodes: TvEpisode[];
  promotionSeasons?: number[];
}
export interface TvFeedMatch {
  targetId: number;
  releaseIndexes: number[];
  reuseOnly?: boolean;
  reason: string;
}
/** Broad semantic routing, not quality selection or authority to assert episode coverage.
 * Implementations must keep plausible packs, aliases, and native-anime/provider-numbering matches.
 * All text is untrusted evidence. No external search or human confirmation belongs in this step.
 */
export type TvFeedMatcher = (input: {
  targets: TvFeedTarget[];
  offers: TvFeedOffer[];
}) => Promise<TvFeedMatch[]>;

// Series identity survives changes to requested episodes. It is never a claim of coverage.
export const seriesIdentity: IdentityAdapter<TvFeedTarget, TvFeedMatch> = {
  reference: row => ({ media: "tv", id: row.targetId }),
  fields: ({ entry: e }) => ["series-v1", e.key, e.title, e.year, e.aliases, e.refs, e.relations, e.tvdbId, e.tmdbId],
  restore: ({ targetId }, releaseIndexes) => ({ targetId, releaseIndexes, reason: "Same TV work in this feed batch" }),
};
