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

type Feed = { endpoint: string; open(): Poll | null };
export type FeedInventory = () => Promise<{ feeds: Feed[]; failure: IndexerFailure | null }>;

/** Every registered feed catches up by overlap, never by scheduled title searches. */
export async function syncIndexerFeeds(ctx: { inventories: FeedInventory[]; live: boolean }): Promise<"done"> {
  // Poll distinct sources independently. A stalled endpoint must not delay
  // a successful page from another indexer or another format. Settle every
  // producer under its owning lease, including on unexpected errors.
  async function settle<T>(calls: Promise<T>[]) {
    const results = await Promise.allSettled(calls);
    const values: T[] = [];
    for (const result of results) {
      if (result.status === "rejected") throw result.reason;
      values.push(result.value);
    }
    return values;
  }
  async function poll(open: () => Poll | null) {
    const feed = open();
    if (!feed || (feed.retryAt && Date.parse(feed.retryAt) > Date.now())) return;
    const anchors = new Set(feed.anchors());
    let snapshot;
    try {
      if (feed.previousFailure) throw new IndexerError(feed.previousFailure);
      snapshot = await pollFeed(anchors, feed.pagination, key => key, feed.page);
    } catch (error) {
      if (isExecutionInterruption(error) || !(error instanceof IndexerError)) throw error;
      feed.fail(error.failure);
      return;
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
  if (!ctx.live) {
    const feeds: Feed[] = [];
    let failure: IndexerFailure | null = null;
    for (const discover of ctx.inventories) {
      const inventory = await discover();
      failure ??= inventory.failure;
      feeds.push(...inventory.feeds);
    }
    for (const feed of feeds) await poll(feed.open);
    if (failure) throw new IndexerError(failure);
    return "done";
  }
  // An endpoint shares one cooldown across formats. Never send four
  // concurrent requests before the first category can report a failure.
  const endpoints = new Map<string, Promise<void>>();
  const failures = await settle(ctx.inventories.map(async discover => {
    const inventory = await discover();
    await settle(inventory.feeds.map(({ endpoint, open }) => {
      const prior = endpoints.get(endpoint) ?? Promise.resolve();
      const next = prior.then(() => poll(open));
      endpoints.set(endpoint, next);
      return next;
    }));
    return inventory.failure;
  }));
  const failure = failures.find(value => value !== null);
  if (failure) throw new IndexerError(failure);
  return "done";
}
