import { randomUUID } from "node:crypto";
import type { MovieRequestView } from "../movies/contracts";
import { ApplicationError } from "./error";

type FeedStatus = {
  url: string; keyConfigured: boolean; pollIntervalMinutes: number; plexSectionId: string;
  baselineId: number | null; activatedAt: string | null;
};
export function movieFeedStatus(d: {
  feed(): FeedStatus;
  latestSync(): { jobId: number; status: string; hasError: boolean } | null;
}) {
  const feed = d.feed();
  const job = d.latestSync();
  return {
    ...feed,
    lastSync: job && {
      jobId: job.jobId, status: job.status,
      error: job.hasError ? "Seerr sync failed; administrators can inspect the operation log." : null,
    },
  };
}

type Origin = {
  externalRequestId: number; createdAt: string; request: MovieRequestView;
  requestedBy: { id: number; displayName?: string | null; username?: string | null };
};
export function listMovieFeed(d: { origins(limit: number): Origin[] }, { limit }: { limit: number }) {
  return {
    items: d.origins(limit).map(({ requestedBy, ...origin }) => ({
      ...origin,
      requester: requestedBy.displayName ?? requestedBy.username ?? `Seerr user ${requestedBy.id}`,
    })),
  };
}

type Sync = { configured(): boolean; enqueue(key: string): number };
function queue(d: Sync) {
  if (!d.configured()) throw new ApplicationError(-32602, "Configure the Seerr request feed URL and API key first");
  return { jobId: d.enqueue(`seerr-manual:${randomUUID()}`) };
}

export function syncMovieFeed(d: Sync) {
  return queue(d);
}

export function backfillMovieFeed(d: Sync) {
  return queue(d);
}
