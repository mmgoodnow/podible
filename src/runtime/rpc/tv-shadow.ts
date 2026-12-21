import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { tvShadowStatus, getTvShadowCase, listTvShadowCases, retryTvShadow, syncTvShadow } from "../../application/tv-shadow";
import type { JobStore } from "../../db/job-store";
import { failureMessage } from "../../job-outcome";
import type { TvShadowRepo } from "../../tv/shadow-repo";
import { tvShadowRouter } from "../../rpc/tv-shadow-router";
import { bind, type RpcServices } from "./binding";

type Sources = Pick<JobStore, "createJob" | "retryJob" | "latestJobByType"> & {
  getSettings(): AppSettings;
  readSettings(): AppSettings | null;
  tvShadow: Pick<TvShadowRepo, "get" | "list">;
};

function sonarrConfigured(tv: AppSettings["tv"]) {
  return Boolean(tv.sonarrUrl.trim() && tv.sonarrApiKey.trim());
}

export function bindings(source: Sources, _services: RpcServices) {
  const { routes } = tvShadowRouter;
  const cases = source.tvShadow;
  return [
    bind(routes.status, tvShadowStatus, () => ({
      configuration: () => {
        const { agents, tv } = (source.readSettings() ?? defaultSettings());
        return {
          sonarrConfigured: sonarrConfigured(tv), agentConfigured: Boolean(agents.apiKey.trim()),
          pathMappingCount: tv.pathMappings.length, pollIntervalMinutes: tv.pollIntervalMinutes,
          lookbackDays: tv.lookbackDays, maxCasesPerSync: tv.maxCasesPerSync,
        };
      },
      latestSync: () => {
        const job = source.latestJobByType("tv_shadow_sync");
        return job && { jobId: job.id, status: job.status, error: failureMessage(job), createdAt: job.created_at };
      },
    })),
    bind(routes.list, listTvShadowCases, () => ({
      cases: ({ cursor, limit, includeHistory }) => cases.list(cursor, limit, includeHistory),
    })),
    bind(routes.get, getTvShadowCase, () => ({ readCase: id => cases.get(id) })),
    bind(routes.sync, syncTvShadow, () => ({
      sonarrConfigured: () => sonarrConfigured(source.getSettings().tv),
      enqueueSync: idempotencyKey => source.createJob({ type: "tv_shadow_sync", idempotencyKey, maxAttempts: 3 }).id,
    })),
    bind(routes.retry, retryTvShadow, (_, { caseId }) => ({
      caseExecution: () => {
        const row = cases.get(caseId);
        const jobId = row?.jobId;
        return jobId ? { status: row.status, finished: Boolean(row.result), retry: () => source.retryJob(jobId).id } : null;
      },
    })),
  ];
}
