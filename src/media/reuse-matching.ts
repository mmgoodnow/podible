import type { MediaType } from "../app-types";
import type { Movie } from "../movies/types";
import type { TvEntry } from "../tv/types";
import { rememberFeedMatch, type FeedDecisions } from "./feed-decisions";
import { bookIdentity, type BookFeedMatcher, type BookFeedTarget } from "../library/feed-identity";
import { filmIdentity, type MovieFeedMatcher } from "../movies/feed";
import { seriesIdentity, type TvFeedMatcher } from "../tv/feed";
import type { Target } from "./backfill-progress";
import { matchUnidentified, type FeedMatch, type IdentityAdapter, type IdentityReceipt, type RecentWorkMatches } from "./feed-identity";
import type { Listing } from "./feed-routing";

type Memory = {
  decisions?: FeedDecisions;
  identify?: RecentWorkMatches["identify"];
};
type Books = Memory & { matchBooks: BookFeedMatcher };
type Films = Memory & { movie(targetId: number): Movie; matchMovies: MovieFeedMatcher };
type Series = Memory & { series(targetId: number): TvEntry; matchSeries: TvFeedMatcher };
export type ReuseMatching = Books & Films & Series & {
  book(targetId: number): Pick<BookFeedTarget, "title" | "author" | "language">;
};

// Reuse receipts identify a work only. Neither a cached match nor a feed
// decision can establish file coverage, byte reuse or download authority.
function identify<T, M extends FeedMatch>(ctx: Memory, entries: Listing[], items: T[],
  adapter: IdentityAdapter<T, M>, receipt: IdentityReceipt | undefined, match: (pending: T[], subset: Listing[]) => Promise<M[]>) {
  return matchUnidentified(items, adapter, receipt, entries, pending =>
    rememberFeedMatch(ctx.decisions, "reuse:v1", entries, pending, adapter, () => ctx.identify
      ? ctx.identify(pending, entries, adapter, subset => match(structuredClone(pending), structuredClone(subset)))
      : match(structuredClone(pending), structuredClone(entries))));
}

export function matchRetainedBooks(ctx: Books, media: MediaType, targets: BookFeedTarget[],
  entries: Listing[], receipt?: IdentityReceipt) {
  return identify(ctx, entries, targets, bookIdentity, receipt, (pending, subset) => {
    const releases = subset.map(({ result }) => {
      if (result.mediaType !== media) throw new Error("Mixed reuse feed media");
      return { ...result, mediaType: media };
    });
    return ctx.matchBooks({ targets: pending, releases });
  });
}

export function matchRetainedMovies(ctx: Films, ids: number[], entries: Listing[], receipt?: IdentityReceipt) {
  const targets = ids.map(targetId => ({ targetId, movie: ctx.movie(targetId) }));
  return identify(ctx, entries, targets, filmIdentity, receipt, (pending, subset) =>
    ctx.matchMovies({ targets: pending, offers: subset.map(({ result: { title, provider, raw } }) =>
      ({ title, provider, attributes: raw })) }));
}

export function matchRetainedSeries(ctx: Series, ids: number[], entries: Listing[], receipt?: IdentityReceipt) {
  const targets = ids.map(targetId => ({ targetId, entry: { ...ctx.series(targetId), episodes: [] }, episodes: [] }));
  return identify(ctx, entries, targets, seriesIdentity, receipt, (pending, subset) =>
    ctx.matchSeries({ targets: pending, offers: subset.map(({ result: { title, provider, sizeBytes, seeders } }) =>
      ({ title, provider, sizeBytes, seeders, attributes: [] })) }));
}

export async function matchRetainedItem(ctx: ReuseMatching, scope: Target["scope"], entries: Listing[]) {
  if (!entries.length) return [];
  const { media, targetId } = scope;
  if (entries.some(e => e.result.mediaType !== media)) throw new Error("Mixed reuse feed media");
  const matches = media === "movie" ? await matchRetainedMovies(ctx, [targetId], entries)
    : media === "tv" ? await matchRetainedSeries(ctx, [targetId], entries)
    : await matchRetainedBooks(ctx, media, [{ bookId: targetId, media, ...ctx.book(targetId) }], entries);
  return [...new Set(matches.flatMap(row => row.releaseIndexes))];
}
