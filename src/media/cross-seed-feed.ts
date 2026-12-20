import { bookFeedTarget } from "@podible/books/feed";
import { discoverFeed } from "@podible/engine/feed";
import { feedBatch, feedEvidence, identityReceipt, type FeedMatch } from "./feed-identity";
import { deferBusyFeed, inboxEntries, matchWithRetry } from "../worker/feed-matching";
import type { JobRow } from "../app-types";
import { assertWorkerActive, type WorkerContext } from "../worker/context";
import { matchRetainedBooks, matchRetainedVideo, type ReuseMatching } from "./reuse-matching";
import { canReuse } from "./reuse-policy";
import { admitItemCopies, itemFeed, retryItemFeed } from "./reuse-items";
import { familyFor } from "./item-family";
import { queueMatchedReuse } from "./cross-seed";
import { bookIdentity } from "../library/feed-matcher";
import { AUTOBRR_ID_PREFIX } from "./autobrr";

type Context = ReuseMatching & Pick<WorkerContext, "assertOperationActive" | "deferProvider" | "itemServices">;
const payload = feedBatch.pick({ releaseIds: true }).extend({ identity: identityReceipt.optional() });
const feedOrigin = (feedId: string) => feedId.startsWith(AUTOBRR_ID_PREFIX) ? "autobrr" as const : "rss" as const;

/** New feed events route to retained content too, independently of missing/upgrade requests. */
export async function discoverCrossSeeds(ctx: Context, job: JobRow): Promise<"done"> {
  const raw = JSON.parse(job.payload_json ?? "{}");
  if (raw?.workId !== undefined) {
    if (raw.pending!==undefined) {
      assertWorkerActive(ctx);
      if (!ctx.itemServices) throw Error("Missing registered family");
      if (retryItemFeed(ctx.repo,ctx.itemServices,job.id,raw)) deferBusyFeed(ctx);
      return "done";
    }
    const batch = itemFeed.parse(raw);
    familyFor(ctx.itemServices?.families,batch.family);
    assertWorkerActive(ctx);
    admitItemCopies(ctx.repo,batch,ctx.itemServices);
    return "done";
  }
  const input = payload.parse(raw);
  const entries = inboxEntries(ctx, input.releaseIds);
  const media = entries[0]!.result.mediaType;
  const receipt = input.identity?.evidence === feedEvidence(entries) ? input.identity : undefined;
  if (entries.some(entry => entry.result.mediaType !== media)) throw new Error("Mixed reuse feed media");
  const eligible = (targetId: number) => canReuse(ctx.repo, { media, targetId });
  function reuse(targetId: number, index: number) {
    assertWorkerActive(ctx);
    const entry = entries[index]!;
    queueMatchedReuse(ctx.repo, { media, targetId }, [{ releaseId: entry.id, origin: feedOrigin(entry.feed_id) }]);
  }
  if (media === "audio" || media === "ebook") {
    const items = ctx.repo.catalog.listAllBooks().filter(book => eligible(book.id))
      .map(book => bookFeedTarget({ book, media }));
    return discoverFeed({
      entries, items, reference: bookIdentity.reference,
      match: batch => matchWithRetry(ctx, () => matchRetainedBooks(ctx, media, batch, entries, receipt)),
      reuse: (item, index) => reuse(item.bookId, index),
    });
  }
  const items = (media === "movie" ? ctx.repo.movies.targets() : ctx.repo.tv.targets())
    .filter(item => eligible(item.id)).map(item => ({ media, targetId: item.id }));
  return discoverFeed<typeof items[number], FeedMatch & { targetId: number }>({
    entries, items, reference: row => ({ media, id: row.targetId }),
    match: batch => matchWithRetry(ctx, () => matchRetainedVideo(ctx, media, batch, entries, receipt)),
    reuse: (item, index) => reuse(item.targetId, index),
  });
}
