import { discoverFeed } from "@podible/engine/feed";
import { feedEvidence, type IdentityReceipt, type FeedMatch } from "./feed-identity";
import { matchRetainedBooks, matchRetainedMovies, matchRetainedSeries } from "./reuse-matching";
import { bookIdentity, type BookFeedTarget } from "../library/feed-identity";
import type { Listing } from "./feed-routing";

type Retained = { retry(): never; queue(targetId: number, index: number): void } & (
  { books(): BookFeedTarget[] } & Parameters<typeof matchRetainedBooks>[0] |
  { targets(): number[] } & (Parameters<typeof matchRetainedMovies>[0] | Parameters<typeof matchRetainedSeries>[0])
);
export type ReuseFeed = Retained | { pending(): boolean; retry(): never } | { copies(): void };

export async function routeRetainedFeed(ctx: Retained,
  entries: Listing[], identity: IdentityReceipt | undefined, match: <T>(run:()=>Promise<T[]>)=>Promise<T[]>) {
  const media = entries[0]!.result.mediaType;
  const receipt = identity?.evidence === feedEvidence(entries) ? identity : undefined;
  if (entries.some(entry => entry.result.mediaType !== media)) throw new Error("Mixed reuse feed media");
  if ("books" in ctx) {
    if (media !== "audio" && media !== "ebook") throw new Error("Not a book feed batch");
    return discoverFeed({
      entries, items: ctx.books(), reference: bookIdentity.reference,
      match: batch => match(() => matchRetainedBooks(ctx, media, batch, entries, receipt)),
      reuse: (item, index) => ctx.queue(item.bookId, index),
    });
  }
  const items = ctx.targets().map(targetId => ({ targetId }));
  return discoverFeed<typeof items[number], FeedMatch & { targetId: number }>({
    entries, items, reference: row => ({ media, id: row.targetId }),
    match: batch => match(() => {
      const ids = batch.map(item => item.targetId);
      return "matchMovies" in ctx ? matchRetainedMovies(ctx, ids, entries, receipt)
        : matchRetainedSeries(ctx, ids, entries, receipt);
    }),
    reuse: (item, index) => ctx.queue(item.targetId, index),
  });
}
