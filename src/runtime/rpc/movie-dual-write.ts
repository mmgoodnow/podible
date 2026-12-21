import type { JobStore } from "../../db/job-store";
import type { Database } from "bun:sqlite";
import { settings } from "../persistence/accounts";
import { movieSeerr } from "../persistence/video";
import { defaultSettings } from "@podible/application/settings";
import { backfillMovieFeed, listMovieFeed, movieFeedStatus, syncMovieFeed } from "../../application/movie-dual-write";
import { seerrInstance } from "../../media/seerr";
import { movieView } from "./video-inputs";
import { movieDualWriteRouter } from "../../rpc/movie-dual-write-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const config = settings(db, jobs.writeFence(db));
  const seerrFeed = movieSeerr(db);
  const view = movieView(db, jobs);
  const { routes } = movieDualWriteRouter;
  const sync = (payload: { backfillRequestIds?: number[] }) => ({
    configured: () => {
      const { url, apiKey } = config.ensureSettings().movies.seerr;
      return Boolean(url && apiKey);
    },
    enqueue: (idempotencyKey: string) =>
      jobs.createJob({ type: "movie_dual_write_sync", payload, idempotencyKey, maxAttempts: 3 }).id,
  });
  return [
    bind(routes.status, movieFeedStatus, () => ({
      feed: () => {
        const { seerr, plexSectionId } = (config.readSettings() ?? defaultSettings()).movies;
        const feed = seerr.url ? seerrFeed.feed(seerrInstance(seerr.url)) : null;
        return {
          url: seerr.url, keyConfigured: Boolean(seerr.apiKey), pollIntervalMinutes: seerr.pollIntervalMinutes,
          baselineId: feed?.baselineId ?? null, activatedAt: feed?.createdAt ?? null, plexSectionId,
        };
      },
      latestSync: () => {
        const job = jobs.latestJobByType("movie_dual_write_sync");
        return job && { jobId: job.id, status: job.status, hasError: Boolean(job.error) };
      },
    })),
    bind(routes.list, listMovieFeed, () => ({
      origins: limit => {
        const { url } = (config.readSettings() ?? defaultSettings()).movies.seerr;
        if (!url) return [];
        return seerrFeed.list(limit, seerrInstance(url)).map(row => {
          const { id, displayName, username } = row.source.requestedBy;
          return {
            externalRequestId: row.externalRequestId, createdAt: row.createdAt,
            requestedBy: { id, displayName, username }, request: view(row.requestId),
          };
        });
      },
    })),
    bind(routes.sync, syncMovieFeed, () => sync({})),
    bind(routes.backfill, backfillMovieFeed, (_, { backfillRequestIds }) =>
      sync({ backfillRequestIds: [...backfillRequestIds] })),
  ];
}
