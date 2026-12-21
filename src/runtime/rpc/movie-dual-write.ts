import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { backfillMovieFeed, listMovieFeed, movieFeedStatus, syncMovieFeed } from "../../application/movie-dual-write";
import type { JobStore } from "../../db/job-store";
import { seerrInstance } from "../../media/seerr";
import type { MovieSeerrRepo } from "../../movies/seerr-repo";
import { movieRequestView } from "../../movies/service";
import { movieDualWriteRouter } from "../../rpc/movie-dual-write-router";
import { bind, type RpcServices } from "./binding";

type Sources = Parameters<typeof movieRequestView>[0] & Pick<JobStore, "latestJobByType" | "createJob"> & {
  getSettings(): AppSettings;
  readSettings(): AppSettings | null;
  movieSeerr: Pick<MovieSeerrRepo, "feed" | "list">;
};

export function bindings(source: Sources, _services: RpcServices) {
  const { routes } = movieDualWriteRouter;
  const sync = (payload: { backfillRequestIds?: number[] }) => ({
    configured: () => {
      const { url, apiKey } = source.getSettings().movies.seerr;
      return Boolean(url && apiKey);
    },
    enqueue: (idempotencyKey: string) =>
      source.createJob({ type: "movie_dual_write_sync", payload, idempotencyKey, maxAttempts: 3 }).id,
  });
  return [
    bind(routes.status, movieFeedStatus, () => ({
      feed: () => {
        const { seerr, plexSectionId } = (source.readSettings() ?? defaultSettings()).movies;
        const feed = seerr.url ? source.movieSeerr.feed(seerrInstance(seerr.url)) : null;
        return {
          url: seerr.url, keyConfigured: Boolean(seerr.apiKey), pollIntervalMinutes: seerr.pollIntervalMinutes,
          baselineId: feed?.baselineId ?? null, activatedAt: feed?.createdAt ?? null, plexSectionId,
        };
      },
      latestSync: () => {
        const job = source.latestJobByType("movie_dual_write_sync");
        return job && { jobId: job.id, status: job.status, hasError: Boolean(job.error) };
      },
    })),
    bind(routes.list, listMovieFeed, () => ({
      origins: limit => {
        const { url } = (source.readSettings() ?? defaultSettings()).movies.seerr;
        if (!url) return [];
        return source.movieSeerr.list(limit, seerrInstance(url)).map(row => {
          const { id, displayName, username } = row.source.requestedBy;
          return {
            externalRequestId: row.externalRequestId, createdAt: row.createdAt,
            requestedBy: { id, displayName, username }, request: movieRequestView(source, row.requestId),
          };
        });
      },
    })),
    bind(routes.sync, syncMovieFeed, () => sync({})),
    bind(routes.backfill, backfillMovieFeed, (_, { backfillRequestIds }) =>
      sync({ backfillRequestIds: [...backfillRequestIds] })),
  ];
}
