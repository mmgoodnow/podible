import type { WorkerTask } from "./context";
import { pollFeed } from "@podible/engine/feed";
import { ingestItemFeed } from "../media/reuse-items";
import { activeFormats } from "../media/formats";
import { libraryFormats } from "@podible/application/formats";
import { createHash } from "node:crypto";
import { isExecutionInterruption } from "../runtime/execution-control";
import { sourceInventory } from "../media/indexer-discovery";
import {
  indexerGateway,
  type IndexerMedia,
  type SearchResult,
} from "../media/indexer-gateway";
import type { DiscoveredIndexer } from "../media/prowlarr";
import { IndexerError, indexerFailure, type IndexerFailure } from "@podible/application/providers";
import { boundedFeedBoundary, feedIdentity, feedReleaseKey } from "../media/release-inbox";
import { enqueueReleaseMatches } from "../media/enqueue-release-matches";
import { assertActive as assertWorkerActive } from "@podible/application/capabilities";
import type { FeedGapDiagnostics } from "../media/feed-gap";

export type IndexerFeedContext = WorkerTask<"releaseInbox" | "transaction" | "catalog" | "movies" | "tv"> & {
  repo: Parameters<typeof enqueueReleaseMatches>[0] & Parameters<typeof ingestItemFeed>[0];
  indexerFeedMediaSources?: (
    media: IndexerMedia,
  ) => Promise<DiscoveredIndexer[]>;
};

/** One category-scoped recent-release feed per provider/media, never scheduled title searches. */
export async function syncIndexerFeeds(
  ctx: IndexerFeedContext,
): Promise<"done"> {
  const settingsKey = () => {
    const { prowlarr, torznab } = ctx.getSettings();
    return createHash("sha256").update(JSON.stringify([prowlarr, torznab])).digest("hex");
  };
  const configuration = settingsKey();
  const active = () => {
    assertWorkerActive(ctx);
    if (settingsKey() !== configuration)
      throw new Error("Indexer configuration changed; start a new feed sync");
  };
  active();
  // Preserve the legacy no-argument injection as movie-only. Typed injection
  // owns all media and avoids accidental real-network calls in movie fixtures.
  const media: IndexerMedia[] = ctx.indexerFeedMediaSources
    ? [...libraryFormats]
    : ctx.indexerFeedSources
      ? ["movie"]
      : activeFormats(ctx.repo);
  const inventory: { source: DiscoveredIndexer; media: IndexerMedia }[] = [];
  let discoveryError: IndexerFailure | null = null;
  for (const kind of media) {
    const {sources,failure} = ctx.indexerFeedMediaSources
      ? {sources:await ctx.indexerFeedMediaSources(kind),failure:null}
      : ctx.indexerFeedSources
        ? {sources:await ctx.indexerFeedSources(),failure:null}
        : await sourceInventory(ctx.getSettings(), kind, "rss");
    discoveryError ??= failure;
    for (const source of sources) inventory.push({
      source: { ...source, categories: { audio: "3030", ebook: "7020", ...source.categories } },
      media: kind,
    });
  }
  const gateway = ctx.indexerFeedGateway ?? indexerGateway;
  for (const { source, media } of inventory) {
    const id = feedIdentity(source, media);
    const key = configuration + ":" + id;
    const receipt = ctx.syncReceipts?.feed(key);
    if (receipt === "committed") continue;
    active();
    const feed = ctx.repo.releaseInbox.ensureFeed(id, indexerFailure(source.name, null, null).provider,
      media, new Date().toISOString());
    if (feed.retry_at && Date.parse(feed.retry_at) > Date.now()) continue;
    const anchors = new Set(ctx.repo.releaseInbox.boundaryKeys(feed));
    let snapshot;
    try {
      if (receipt && receipt.previous === feed.last_success_at)
        throw new IndexerError(indexerFailure(source.name, receipt.status, receipt.retryAt));
      snapshot = await pollFeed<SearchResult<IndexerMedia>>(anchors, source.supportsPagination, feedReleaseKey,
        async (offset, limit) => {
          active();
          const page = await gateway.page(source, media, offset, limit);
          active();
          return page;
        });
    } catch (error) {
      if (isExecutionInterruption(error)) throw error;
      active();
      if (!(error instanceof IndexerError)) throw error;
      const { failure } = error;
      // A failed SQLite write must not immediately hit a rate-limited provider again.
      ctx.syncReceipts?.recordFeed(key, { status: failure.status, retryAt: failure.retryAt, previous: feed.last_success_at });
      ctx.repo.releaseInbox.fail(id, failure, new Date().toISOString(), feed.last_success_at);
      continue;
    }
    const { keys, results } = snapshot;
    const gap = snapshot.gap
      ? "The previous feed boundary was not found within the available/bounded feed history. Some releases may have been missed; no per-title search was started."
      : null;
    ctx.repo.transaction(() => {
      active();
      const now = new Date().toISOString();
      const inserted = ctx.repo.releaseInbox.ingest(id, results, now);
      enqueueReleaseMatches(ctx.repo, id, media, inserted);
      const boundary = boundedFeedBoundary([...keys, ...anchors]);
      const diagnostics: FeedGapDiagnostics | null = snapshot.gap ? {
        ...snapshot.gap, version: 1, detectedAt: now,
        previousSuccessAt: feed.last_success_at, previousPollAt: feed.last_polled_at,
        previousPollFailed: feed.last_error !== null,
      } : null;
      ctx.repo.releaseInbox.succeed(id, keys[0] ?? null, gap, now, feed.head_key, boundary, feed.boundary_json, diagnostics);
      ctx.syncReceipts?.recordFeed(key, "committed");
    });
  }
  const services = ctx.itemServices;
  if (services?.recent) for (const {family} of services.families) {
    active();
    const batches = await services.recent(family);
    ctx.repo.transaction(()=>{
      active();
      const grouped = new Map<string,typeof batches[number]["offers"]>();
      for (const {workId,offers} of batches) {
        const rows = grouped.get(workId) ?? [];
        for (const offer of offers) rows.push(offer);
        grouped.set(workId,rows);
      }
      for (const [workId,offers] of grouped) ingestItemFeed(ctx.repo,services,workId,offers,family);
    });
  }
  if (discoveryError) throw new IndexerError(discoveryError);
  return "done";
}
