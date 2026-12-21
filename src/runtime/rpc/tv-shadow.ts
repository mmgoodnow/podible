import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { tvShadow } from "../persistence/video";
import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { tvShadowStatus, getTvShadowCase, listTvShadowCases, retryTvShadow, syncTvShadow } from "../../application/tv-shadow";
import { failureMessage } from "../../job-outcome";
import { tvShadowRouter } from "../../rpc/tv-shadow-router";
import { bind } from "./binding";

function sonarrConfigured(tv: AppSettings["tv"]) {
  return Boolean(tv.sonarrUrl.trim() && tv.sonarrApiKey.trim());
}

export function bindings(db: Database, jobs: JobStore) {
  const config = settings(db, jobs.writeFence(db));
  const cases = tvShadow(db, jobs);
  const { routes } = tvShadowRouter;
  return [
    bind(routes.status, tvShadowStatus, () => ({
      configuration: () => {
        const { agents, tv } = (config.readSettings() ?? defaultSettings());
        return {
          sonarrConfigured: sonarrConfigured(tv), agentConfigured: Boolean(agents.apiKey.trim()),
          pathMappingCount: tv.pathMappings.length, pollIntervalMinutes: tv.pollIntervalMinutes,
          lookbackDays: tv.lookbackDays, maxCasesPerSync: tv.maxCasesPerSync,
        };
      },
      latestSync: () => {
        const job = jobs.latestJobByType("tv_shadow_sync");
        return job && { jobId: job.id, status: job.status, error: failureMessage(job), createdAt: job.created_at };
      },
    })),
    bind(routes.list, listTvShadowCases, () => ({
      cases: ({ cursor, limit, includeHistory }) => cases.list(cursor, limit, includeHistory),
    })),
    bind(routes.get, getTvShadowCase, () => ({ readCase: id => cases.get(id) })),
    bind(routes.sync, syncTvShadow, () => ({
      sonarrConfigured: () => sonarrConfigured(config.ensureSettings().tv),
      enqueueSync: idempotencyKey => jobs.createJob({ type: "tv_shadow_sync", idempotencyKey, maxAttempts: 3 }).id,
    })),
    bind(routes.retry, retryTvShadow, (_, { caseId }) => ({
      caseExecution: () => {
        const row = cases.get(caseId);
        const jobId = row?.jobId;
        return jobId ? { status: row.status, finished: Boolean(row.result), retry: () => jobs.retryJob(jobId).id } : null;
      },
    })),
  ];
}
