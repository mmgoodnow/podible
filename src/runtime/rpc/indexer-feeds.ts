import { feedStatus, releases, syncFeeds } from "../../application/indexer-feeds";
import type { JobStore } from "../../db/job-store";
import type { SettingsStore } from "../../db/settings-store";
import { readFeedGapDiagnostics } from "../../media/feed-gap";
import type { ReleaseInboxRepo } from "../../media/release-inbox";
import { indexerFeedsRouter } from "../../rpc/indexer-feeds-router";
import { bind, type RpcServices } from "./binding";

type Sources = Pick<JobStore, "latestJobByType" | "createJob"> & Pick<SettingsStore, "readSettings"> & {
  releaseInbox: Pick<ReleaseInboxRepo, "releaseFeedPage" | "feeds">;
};

export function bindings(sources: Sources, _services: RpcServices) {
  const routes = indexerFeedsRouter.routes;
  function configured() {
    const settings = sources.readSettings();
    return Boolean(settings?.prowlarr.url || settings?.torznab.length);
  }
  function latest(type: "indexer_feed_sync" | "movie_feed_match" | "book_feed_match") {
    const job = sources.latestJobByType(type);
    return job ? { id: job.id, status: job.status, hasError: Boolean(job.error) } : null;
  }
  return [
    bind(routes.releases, releases, () => ({
      page: input => sources.releaseInbox.releaseFeedPage(input),
    })),
    bind(routes.status, feedStatus, () => ({
      configured,
      latestSync: () => latest("indexer_feed_sync"),
      latestMovieMatch: () => latest("movie_feed_match"),
      latestBookMatch: () => latest("book_feed_match"),
      feeds: () => sources.releaseInbox.feeds().map(f => ({
        id: f.id, provider: f.provider, mediaType: f.media_type,
        lastPolledAt: f.last_polled_at, lastSuccessAt: f.last_success_at, error: f.last_error,
        retryAt: f.retry_at, gapSince: f.gap_since, gapNote: f.gap_note,
        gapDiagnostics: readFeedGapDiagnostics(f.gap_diagnostics_json),
      })),
    })),
    bind(routes.sync, syncFeeds, () => ({
      configured,
      enqueueSync: (idempotencyKey, maxAttempts) =>
        sources.createJob({ type: "indexer_feed_sync", idempotencyKey, maxAttempts }).id,
    })),
  ];
}
