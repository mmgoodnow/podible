import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { movieShadow } from "../persistence/video";
import { defaultSettings } from "@podible/application/settings";
import { movieShadowStatus, getMovieShadowCase, listMovieShadowCases, retryMovieShadow, reviewMovieShadow, syncMovieShadow } from "../../application/movie-shadow";
import { failureMessage } from "../../job-outcome";
import { movieShadowRouter } from "../../rpc/movie-shadow-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const config = settings(db, jobs.writeFence(db));
  const cases = movieShadow(db, jobs);
  const { routes } = movieShadowRouter;
  return [
    bind(routes.status, movieShadowStatus, () => ({
      configuration: () => {
        const s = (config.readSettings() ?? defaultSettings()).movies.shadow;
        return {
          enabled: s.enabled, radarrUrl: s.radarrUrl, keyConfigured: Boolean(s.radarrApiKey),
          pollIntervalMinutes: s.pollIntervalMinutes, lookbackDays: s.lookbackDays, maxCasesPerSync: s.maxCasesPerSync,
          pathMappings: s.pathMappings.map(({ remoteRoot, localRoot }) => ({ remoteRoot, localRoot })),
        };
      },
      latestSync: () => {
        const job = jobs.latestJobByType("movie_shadow_sync");
        return job && { jobId: job.id, status: job.status, error: failureMessage(job), createdAt: job.created_at };
      },
    })),
    bind(routes.list, listMovieShadowCases, () => ({
      cases: ({ cursor, limit, includeHistory }) => cases.list(cursor, limit, includeHistory),
    })),
    bind(routes.get, getMovieShadowCase, () => ({ readCase: id => cases.get(id) })),
    bind(routes.sync, syncMovieShadow, () => ({
      enabled: () => config.ensureSettings().movies.shadow.enabled,
      enqueueSync: idempotencyKey => jobs.createJob({ type: "movie_shadow_sync", idempotencyKey, maxAttempts: 3 }).id,
    })),
    bind(routes.retry, retryMovieShadow, (_, { caseId }) => ({
      caseExecution: () => {
        const row = cases.get(caseId);
        const jobId = row?.jobId;
        return jobId ? { status: row.status, retry: () => jobs.retryJob(jobId).id } : null;
      },
    })),
    bind(routes.review, reviewMovieShadow, ({ userId }, { caseId }) => ({
      readCase: id => cases.get(id),
      recordReview: review => cases.review(caseId, { ...review, userId }),
    })),
  ];
}
