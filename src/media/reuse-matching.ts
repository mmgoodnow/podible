import type { MediaType } from "../app-types";
import type { Stores, Settings } from "../runtime/capabilities";
import type { ModelProvider } from "@openai/agents-core";
import type { TvFeedMatcher } from "../tv/feed";
import { rememberFeedMatch, type FeedDecisions } from "./feed-decisions";
import { bookIdentity, createBookFeedMatcher, type BookFeedTarget } from "../library/feed-matcher";
import { createMovieFeedMatcher, filmIdentity } from "../movies/agents";
import { createTvFeedMatcher, seriesIdentity } from "../tv/feed-agent";
import type { CrossSeedScope } from "./cross-seed-state";
import { matchUnidentified, type FeedMatch, type IdentityAdapter, type IdentityReceipt, type RecentWorkMatches } from "./feed-identity";
import type { IndexerMedia, SearchResult } from "./indexer-gateway";
import { releaseOfferFromResult } from "./release-offer";

export type FeedMatchers = {
  modelProvider?: ModelProvider;
  bookFeedMatcher?: ReturnType<typeof createBookFeedMatcher>;
  movieFeedMatcher?: ReturnType<typeof createMovieFeedMatcher>;
  tvFeedMatcher?: TvFeedMatcher;
  feedDecisions?: FeedDecisions;
  recentWorkMatches?: RecentWorkMatches;
};
type MatcherContext = Settings & FeedMatchers;
export type ReuseMatching = Stores<"movies" | "tv" | "catalog"> & MatcherContext;
type Entry = { id: number; result: SearchResult<IndexerMedia> };

// Reuse receipts identify a work only. Neither a cached match nor a feed
// decision can establish file coverage, byte reuse or download authority.
function identify<T, M extends FeedMatch>(ctx: FeedMatchers, entries: Entry[], items: T[],
  adapter: IdentityAdapter<T, M>, receipt: IdentityReceipt | undefined, match: (pending: T[], subset: Entry[]) => Promise<M[]>) {
  return matchUnidentified(items, adapter, receipt, entries, pending =>
    rememberFeedMatch(ctx.feedDecisions, "reuse:v1", entries, pending, adapter, () => ctx.recentWorkMatches
      ? ctx.recentWorkMatches.identify(pending, entries, adapter, subset => match(structuredClone(pending), structuredClone(subset)))
      : match(structuredClone(pending), structuredClone(entries))));
}

export function matchRetainedBooks(ctx: MatcherContext, media: MediaType, targets: BookFeedTarget[],
  entries: Entry[], receipt?: IdentityReceipt) {
  return identify(ctx, entries, targets, bookIdentity, receipt, (pending, subset) => {
    const releases = subset.map(({ result }) => {
      if (result.mediaType !== media) throw new Error("Mixed reuse feed media");
      return { ...result, mediaType: media };
    });
    return (ctx.bookFeedMatcher ?? createBookFeedMatcher(ctx.getSettings(), ctx.modelProvider))({ targets: pending, releases });
  });
}

export function matchRetainedVideo(ctx: MatcherContext & Stores<"movies" | "tv">, media: "movie" | "tv", scopes: CrossSeedScope[],
  entries: Entry[], receipt?: IdentityReceipt) {
  if (scopes.some(scope => scope.media !== media) || entries.some(e => e.result.mediaType !== media))
    throw new Error("Mixed reuse feed media");
  if (media === "movie") {
    const targets = scopes.map(({ targetId }) => {
      const row = ctx.repo.movies.target(targetId)!;
      return { targetId, movie: ctx.repo.movies.movie(row.movie_id)! };
    });
    return identify(ctx, entries, targets, filmIdentity, receipt, (pending, subset) =>
      (ctx.movieFeedMatcher ?? createMovieFeedMatcher(ctx.getSettings(), ctx.modelProvider))({
        targets: pending, offers: subset.map(e => ({ ...releaseOfferFromResult(e.result), inboxId: e.id })),
      }));
  }
  const targets = scopes.map(({ targetId }) => {
    const row = ctx.repo.tv.target(targetId)!, entry = ctx.repo.tv.entry(row.entry_id)!;
    return { targetId, entry: { ...entry, episodes: [] }, episodes: [] };
  });
  return identify(ctx, entries, targets, seriesIdentity, receipt, (pending, subset) =>
    (ctx.tvFeedMatcher ?? createTvFeedMatcher(ctx.getSettings(), ctx.modelProvider, "reuse"))({
      targets: pending, offers: subset.map(({ result: { title, provider, sizeBytes, seeders } }) =>
        ({ title, provider, sizeBytes, seeders, attributes: [] })),
    }));
}

export async function matchRetainedItem(ctx: ReuseMatching, scope: CrossSeedScope, entries: Entry[]) {
  if (!entries.length) return [];
  const { media, targetId } = scope;
  if (media === "movie" || media === "tv") {
    const matches = await matchRetainedVideo(ctx, media, [scope], entries);
    return [...new Set(matches.flatMap(row => row.releaseIndexes))];
  }
  const { title, author, language } = ctx.repo.catalog.getBookRow(targetId)!;
  const matches = await matchRetainedBooks(ctx, media, [{ bookId: targetId, media, title, author, language }], entries);
  return [...new Set(matches.flatMap(row => row.releaseIndexes))];
}
