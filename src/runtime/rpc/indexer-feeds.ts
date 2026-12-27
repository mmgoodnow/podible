import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { settings } from "../persistence/accounts";
import { releaseInbox } from "../persistence/transfers";
import { feedStatus, releases, syncFeeds } from "../../application/indexer-feeds";
import { readFeedGapDiagnostics } from "../../media/feed-gap";
import { indexerFeedsRouter } from "../../rpc/indexer-feeds-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: LibraryStore) {
  const config = settings(db);
  const inbox = releaseInbox(db);
  const routes = indexerFeedsRouter.routes;
  function configured() {
    const settings = config.readSettings();
    return Boolean(settings?.prowlarr.url || settings?.torznab.length);
  }
  function latest(type: "indexer_feed_sync" | "movie_feed_match" | "book_feed_match") {
    const job = jobs.latestJobByType(type);
    return job ? { id: job.id, status: job.status, hasError: Boolean(job.error) } : null;
  }
  return [
    bind(routes.releases, releases, () => ({
      page: input => inbox.releaseFeedPage(input),
    })),
    bind(routes.status, feedStatus, () => ({
      configured,
      latestSync: () => latest("indexer_feed_sync"),
      latestMovieMatch: () => latest("movie_feed_match"),
      latestBookMatch: () => latest("book_feed_match"),
      feeds: () => inbox.feeds().map(f => ({
        id: f.id, provider: f.provider, mediaType: f.media_type,
        lastPolledAt: f.last_polled_at, lastSuccessAt: f.last_success_at, error: f.last_error,
        retryAt: f.retry_at, gapSince: f.gap_since, gapNote: f.gap_note,
        gapDiagnostics: readFeedGapDiagnostics(f.gap_diagnostics_json),
      })),
    })),
    bind(routes.sync, syncFeeds, () => ({
      configured,
      enqueueSync: (idempotencyKey, maxAttempts) =>
        jobs.schedule({ type: "indexer_feed_sync", idempotencyKey, maxAttempts }).id,
    })),
  ];
}
