import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { movieShadowStatus, getMovieShadowCase, listMovieShadowCases, retryMovieShadow, reviewMovieShadow, syncMovieShadow } from "../../application/movie-shadow";
import type { JobStore } from "../../db/job-store";
import { failureMessage } from "../../job-outcome";
import type { MovieShadowRepo } from "../../movies/shadow-repo";
import { movieShadowRouter } from "../../rpc/movie-shadow-router";
import { bind, type RpcServices } from "./binding";

type Sources = Pick<JobStore, "createJob" | "retryJob" | "latestJobByType"> & {
  getSettings(): AppSettings;
  readSettings(): AppSettings | null;
  movieShadow: Pick<MovieShadowRepo, "get" | "list" | "review">;
};

export function bindings(source: Sources, _services: RpcServices) {
  const { routes } = movieShadowRouter;
  const cases = source.movieShadow;
  return [
    bind(routes.status, movieShadowStatus, () => ({
      configuration: () => {
        const s = (source.readSettings() ?? defaultSettings()).movies.shadow;
        return {
          enabled: s.enabled, radarrUrl: s.radarrUrl, keyConfigured: Boolean(s.radarrApiKey),
          pollIntervalMinutes: s.pollIntervalMinutes, lookbackDays: s.lookbackDays, maxCasesPerSync: s.maxCasesPerSync,
          pathMappings: s.pathMappings.map(({ remoteRoot, localRoot }) => ({ remoteRoot, localRoot })),
        };
      },
      latestSync: () => {
        const job = source.latestJobByType("movie_shadow_sync");
        return job && { jobId: job.id, status: job.status, error: failureMessage(job), createdAt: job.created_at };
      },
    })),
    bind(routes.list, listMovieShadowCases, () => ({
      cases: ({ cursor, limit, includeHistory }) => cases.list(cursor, limit, includeHistory),
    })),
    bind(routes.get, getMovieShadowCase, () => ({ readCase: id => cases.get(id) })),
    bind(routes.sync, syncMovieShadow, () => ({
      enabled: () => source.getSettings().movies.shadow.enabled,
      enqueueSync: idempotencyKey => source.createJob({ type: "movie_shadow_sync", idempotencyKey, maxAttempts: 3 }).id,
    })),
    bind(routes.retry, retryMovieShadow, (_, { caseId }) => ({
      caseExecution: () => {
        const row = cases.get(caseId);
        const jobId = row?.jobId;
        return jobId ? { status: row.status, retry: () => source.retryJob(jobId).id } : null;
      },
    })),
    bind(routes.review, reviewMovieShadow, ({ userId }, { caseId }) => ({
      readCase: id => cases.get(id),
      recordReview: review => cases.review(caseId, { ...review, userId }),
    })),
  ];
}
