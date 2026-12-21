import { pollFeed } from "@podible/engine/feed";
import { IndexerError, type IndexerFailure } from "@podible/application/providers";
import type { Selection } from "@podible/application/item-command";
import { isExecutionInterruption } from "../runtime/execution-control";
import type { FeedGapDiagnostics } from "../media/feed-gap";

type Poll = {
  previousSuccessAt: string | null;
  previousPollAt: string | null;
  previousPollFailed: boolean;
  retryAt: string | null;
  anchors(): string[];
  pagination?: boolean;
  previousFailure?: IndexerFailure;
  page(offset: number, limit: number): Promise<{ results: string[]; count: number; total: number | null }>;
  fail(failure: IndexerFailure): void;
  commit(keys: string[], anchors: string[], now: string, gap: string | null, diagnostics: FeedGapDiagnostics | null): void;
};

type Sync = {
  inventories: (() => Promise<{ feeds: (() => Poll | null)[]; failure: IndexerFailure | null }>)[];
  catalogs: {
    recent(): Promise<readonly { workId: string; offers: Selection[] }[]>;
    ingest(grouped: ReadonlyMap<string, Selection[]>): void;
  }[];
};

/** One category-scoped recent-release feed per provider/media, never scheduled title searches. */
export async function syncIndexerFeeds(ctx: Sync): Promise<"done"> {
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
    feed.commit(snapshot.keys, [...anchors], now, gap, diagnostics);
  }
  for (const catalog of ctx.catalogs) {
    const grouped = new Map<string, Selection[]>();
    for (const {workId, offers} of await catalog.recent()) {
      const rows = grouped.get(workId) ?? [];
      for (const offer of offers) rows.push(offer);
      grouped.set(workId, rows);
    }
    catalog.ingest(grouped);
  }
  if (discoveryError) throw new IndexerError(discoveryError);
  return "done";
}
