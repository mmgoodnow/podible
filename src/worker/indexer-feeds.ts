import { pollFeed } from "@podible/engine/feed";
import { IndexerError, type IndexerFailure } from "@podible/application/providers";
import { isExecutionInterruption } from "../runtime/execution-control";
import type { FeedGapDiagnostics } from "../media/feed-gap";

export type Poll = {
  previousSuccessAt: string | null;
  previousPollAt: string | null;
  previousPollFailed: boolean;
  retryAt: string | null;
  anchors(): string[];
  pagination?: boolean;
  previousFailure?: IndexerFailure;
  page(offset: number, limit: number): Promise<{ results: string[]; count: number; total: number | null }>;
  fail(failure: IndexerFailure): void;
  commit(keys: string[], now: string, gap: string | null, diagnostics: FeedGapDiagnostics | null): void;
};

export type FeedInventory = () => Promise<{ feeds: (() => Poll | null)[]; failure: IndexerFailure | null }>;

/** Every registered feed catches up by overlap, never by scheduled title searches. */
export async function syncIndexerFeeds(ctx: { inventories: FeedInventory[] }): Promise<"done"> {
  const feeds: (() => Poll | null)[] = [];
  let discoveryError: IndexerFailure | null = null;
  for (const discover of ctx.inventories) {
    const inventory = await discover();
    discoveryError ??= inventory.failure;
    feeds.push(...inventory.feeds);
  }
  for (const open of feeds) {
    const feed = open();
    if (!feed || (feed.retryAt && Date.parse(feed.retryAt) > Date.now())) continue;
    const anchors = new Set(feed.anchors());
    let snapshot;
    try {
      if (feed.previousFailure) throw new IndexerError(feed.previousFailure);
      snapshot = await pollFeed(anchors, feed.pagination, key => key, feed.page);
    } catch (error) {
      if (isExecutionInterruption(error) || !(error instanceof IndexerError)) throw error;
      feed.fail(error.failure);
      continue;
    }
    const now = new Date().toISOString();
    const gap = snapshot.gap
      ? "The previous feed boundary was not found within the available/bounded feed history. Some releases may have been missed; no per-title search was started."
      : null;
    const diagnostics: FeedGapDiagnostics | null = snapshot.gap ? {
      ...snapshot.gap, version: 1, detectedAt: now,
      previousSuccessAt: feed.previousSuccessAt, previousPollAt: feed.previousPollAt,
      previousPollFailed: feed.previousPollFailed,
    } : null;
    feed.commit(snapshot.keys, now, gap, diagnostics);
  }
  if (discoveryError) throw new IndexerError(discoveryError);
  return "done";
}
