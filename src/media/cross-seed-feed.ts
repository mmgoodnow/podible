import { bookFeedTarget } from "@podible/books/feed";
import { discoverFeed } from "@podible/engine/feed";
import { feedEvidence, type IdentityReceipt, type FeedMatch } from "./feed-identity";
import { assertActive, type Lease } from "@podible/application/capabilities";
import { matchRetainedBooks, matchRetainedVideo, type ReuseMatching } from "./reuse-matching";
import type { ReleaseInboxRepo } from "./release-inbox";
import { canReuse } from "./reuse-policy";
import { queueMatchedReuse } from "./cross-seed";
import { bookIdentity } from "../library/feed-matcher";
import { AUTOBRR_ID_PREFIX } from "./autobrr";

type FeedRouting = ReuseMatching & { readonly repo: Parameters<typeof queueMatchedReuse>[0] };

const feedOrigin = (feedId: string) => feedId.startsWith(AUTOBRR_ID_PREFIX) ? "autobrr" as const : "rss" as const;

/** New feed events route to retained content too, independently of missing/upgrade requests. */
export async function routeRetainedFeed(ctx: FeedRouting & Lease, entries: ReturnType<ReleaseInboxRepo["entries"]>,
  identity: IdentityReceipt | undefined, match: <T>(run:()=>Promise<T[]>)=>Promise<T[]>) {
  const media = entries[0]!.result.mediaType;
  const receipt = identity?.evidence === feedEvidence(entries) ? identity : undefined;
  if (entries.some(entry => entry.result.mediaType !== media)) throw new Error("Mixed reuse feed media");
  const eligible = (targetId: number) => canReuse(ctx.repo, { media, targetId });
  function reuse(targetId: number, index: number) {
    assertActive(ctx);
    const entry = entries[index]!;
    queueMatchedReuse(ctx.repo, { media, targetId }, [{ releaseId: entry.id, origin: feedOrigin(entry.feed_id) }]);
  }
  if (media === "audio" || media === "ebook") {
    const items = ctx.repo.catalog.listAllBooks().filter(book => eligible(book.id))
      .map(book => bookFeedTarget({ book, media }));
    return discoverFeed({
      entries, items, reference: bookIdentity.reference,
      match: batch => match(() => matchRetainedBooks(ctx, media, batch, entries, receipt)),
      reuse: (item, index) => reuse(item.bookId, index),
    });
  }
  const items = (media === "movie" ? ctx.repo.movies.targets() : ctx.repo.tv.targets())
    .filter(item => eligible(item.id)).map(item => ({ media, targetId: item.id }));
  return discoverFeed<typeof items[number], FeedMatch & { targetId: number }>({
    entries, items, reference: row => ({ media, id: row.targetId }),
    match: batch => match(() => matchRetainedVideo(ctx, media, batch, entries, receipt)),
    reuse: (item, index) => reuse(item.targetId, index),
  });
}
