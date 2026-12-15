import { feedBatch, feedEvidence, identityReceipt, type FeedMatch } from "./feed-identity";
import { matchWithRetry } from "../worker/feed-matching";
import type { JobRow } from "../app-types";
import { assertWorkerActive, durableStep, type WorkerContext } from "../worker/context";
import { matchRetainedBooks, matchRetainedVideo, type ReuseMatching } from "./reuse-matching";
import { canReuse } from "./reuse-policy";
import { queueMatchedReuse } from "./cross-seed";
import type { IndexerMedia } from "./indexer-gateway";
import { AUTOBRR_ID_PREFIX } from "./autobrr";

type Context = ReuseMatching & Pick<WorkerContext, "execution" | "assertOperationActive" | "deferProvider">;
const payload = feedBatch.pick({ releaseIds: true }).extend({ identity: identityReceipt.optional() });
const feedOrigin = (feedId: string) => feedId.startsWith(AUTOBRR_ID_PREFIX) ? "autobrr" as const : "rss" as const;

/** New feed events route to retained content too, independently of missing/upgrade requests. */
export async function discoverCrossSeeds(ctx: Context, job: JobRow): Promise<"done"> {
  const input = payload.parse(JSON.parse(job.payload_json ?? "{}"));
  const entries = ctx.repo.releaseInbox.entries(input.releaseIds);
  if (entries.length !== new Set(input.releaseIds).size) throw new Error("Reuse feed batch is missing retained entries");
  const media = entries[0]!.result.mediaType;
  const receipt = input.identity?.evidence === feedEvidence(entries) ? input.identity : undefined;
  if (entries.some(entry => entry.result.mediaType !== media)) throw new Error("Mixed reuse feed media");
  const eligible = (targetId: number) => canReuse(ctx.repo, { media, targetId });
  if (media === "audio" || media === "ebook") {
    const books = await durableStep(ctx, "reuse-feed:scopes", () => ctx.repo.catalog.listAllBooks()
      .filter(book => eligible(book.id))
      .map(book => ({ bookId: book.id, media, title: book.title, author: book.author, language: book.language })));
    return queueMatches(ctx, media, entries, books, batch => matchRetainedBooks(ctx, media, batch, entries, receipt),
      row => row.media === media ? row.bookId : null);
  }
  const scopes = await durableStep(ctx, "reuse-feed:scopes", () =>
    (media === "movie" ? ctx.repo.movies.targets() : ctx.repo.tv.targets())
      .filter(item => eligible(item.id)).map(item => ({ media, targetId: item.id })));
  return queueMatches(ctx, media, entries, scopes, batch => matchRetainedVideo(ctx, media, batch, entries, receipt),
    row => row.targetId);
}

// The journal stores the original format-specific rows. Check those rows
// against their saved batch, then check current ownership before enqueue.
async function queueMatches<T, M extends FeedMatch>(ctx: Context, media: IndexerMedia,
  entries: { id: number; feed_id: string }[], items: T[], match: (batch: T[]) => Promise<M[]>,
  identify: (row: T | M) => number | null): Promise<"done"> {
  for (let offset = 0; offset < items.length; offset += 50) {
    const batch = items.slice(offset, offset + 50);
    const allowed = new Set(batch.map(identify));
    const matches = await matchWithRetry(ctx, `reuse-feed:match:${offset}`, () => match(batch));
    for (const row of matches) {
      const targetId = identify(row);
      if (!targetId || !allowed.has(targetId) || !row.releaseIndexes.length ||
          row.releaseIndexes.some(index => !Number.isInteger(index) || !entries[index]))
        throw new Error("Reuse matcher returned an unknown scope/release");
      const scope = { media, targetId };
      for (const index of new Set(row.releaseIndexes)) {
        const entry = entries[index]!;
        await durableStep(ctx, `reuse-feed:queue:${targetId}:${entry.id}`, () => {
          assertWorkerActive(ctx);
          queueMatchedReuse(ctx.repo, scope, [{ releaseId: entry.id, origin: feedOrigin(entry.feed_id) }]);
        });
      }
    }
  }
  return "done";
}
