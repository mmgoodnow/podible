import type { Database } from "bun:sqlite";
import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import * as shadow from "../../application/shadow";
import type { JobStore } from "../../db/job-store";
import { failureMessage } from "../../job-outcome";
import { movieShadowRouter } from "../../rpc/movie-shadow-router";
import { tvShadowRouter } from "../../rpc/tv-shadow-router";
import { settings } from "../persistence/accounts";
import { movieShadow, tvShadow } from "../persistence/video";
import { bind } from "./binding";

const sonarrConfigured = (tv: AppSettings["tv"]) => Boolean(tv.sonarrUrl.trim() && tv.sonarrApiKey.trim());

function observation<T extends { id: number; jobId: number | null; status: string }, C>(
  jobs: JobStore, type: "movie_shadow_sync" | "tv_shadow_sync",
  store: { list(cursor: number | undefined, limit: number, history: boolean): T[]; get(id: number): T | null },
  configuration: () => C,
) {
  return {
    statusOperation: shadow.shadowStatus<C>,
    listOperation: shadow.listCases<T>,
    status: () => ({
      configuration,
      latestSync() {
        const job = jobs.latestJobByType(type);
        return job && { jobId: job.id, status: job.status, error: failureMessage(job), createdAt: job.created_at };
      },
    }),
    list: () => ({ cases: ({ cursor, limit, includeHistory }: Parameters<typeof shadow.listCases>[1]) =>
      store.list(cursor, limit, includeHistory) }),
    get: () => ({ readCase: (id: number) => store.get(id) }),
    enqueueSync: (idempotencyKey: string) => jobs.createJob({ type, idempotencyKey, maxAttempts: 3 }).id,
    execution(id: number) {
      const row = store.get(id);
      const jobId = row?.jobId;
      return row && jobId ? { row, retry: () => jobs.retryJob(jobId).id } : null;
    },
  };
}

export function bindings(db: Database, jobs: JobStore) {
  const config = settings(db, jobs.writeFence(db));
  const films = movieShadow(db, jobs);
  const movie = observation(jobs, "movie_shadow_sync", films, () => {
    const s = (config.readSettings() ?? defaultSettings()).movies.shadow;
    return {
      enabled: s.enabled, radarrUrl: s.radarrUrl, keyConfigured: Boolean(s.radarrApiKey),
      pollIntervalMinutes: s.pollIntervalMinutes, lookbackDays: s.lookbackDays, maxCasesPerSync: s.maxCasesPerSync,
      pathMappings: s.pathMappings.map(({ remoteRoot, localRoot }) => ({ remoteRoot, localRoot })),
    };
  });
  const tv = observation(jobs, "tv_shadow_sync", tvShadow(db, jobs), () => {
    const { agents, tv } = config.readSettings() ?? defaultSettings();
    return {
      sonarrConfigured: sonarrConfigured(tv), agentConfigured: Boolean(agents.apiKey.trim()),
      pathMappingCount: tv.pathMappings.length, pollIntervalMinutes: tv.pollIntervalMinutes,
      lookbackDays: tv.lookbackDays, maxCasesPerSync: tv.maxCasesPerSync,
    };
  });
  const m = movieShadowRouter.routes, t = tvShadowRouter.routes;
  return [
    bind(m.status, movie.statusOperation, movie.status),
    bind(t.status, tv.statusOperation, tv.status),
    bind(m.list, movie.listOperation, movie.list),
    bind(t.list, tv.listOperation, tv.list),
    bind(m.get, shadow.getMovieShadowCase, movie.get),
    bind(t.get, shadow.getTvShadowCase, tv.get),
    bind(m.sync, shadow.syncMovieShadow, () => ({
      enabled: () => config.ensureSettings().movies.shadow.enabled, enqueueSync: movie.enqueueSync,
    })),
    bind(t.sync, shadow.syncTvShadow, () => ({
      sonarrConfigured: () => sonarrConfigured(config.ensureSettings().tv), enqueueSync: tv.enqueueSync,
    })),
    bind(m.retry, shadow.retryMovieShadow, (_, { caseId }) => ({
      caseExecution() {
        const e = movie.execution(caseId);
        return e && { status: e.row.status, retry: e.retry };
      },
    })),
    bind(t.retry, shadow.retryTvShadow, (_, { caseId }) => ({
      caseExecution() {
        const e = tv.execution(caseId);
        return e && { status: e.row.status, finished: Boolean(e.row.result), retry: e.retry };
      },
    })),
    bind(m.review, shadow.reviewMovieShadow, ({ userId }, { caseId }) => ({
      ...movie.get(),
      recordReview: review => films.review(caseId, { ...review, userId }),
    })),
  ];
}
