import { randomUUID } from "node:crypto";
import type { DecisionSummary } from "@podible/application/decision-summary";
import type { LibraryFormat } from "@podible/application/formats";
import { INDEXER_FEED_INTERVAL_MS } from "@podible/application/providers";
import type { FeedGapDiagnostics } from "../media/feed-gap";
import { ApplicationError } from "./error";

type ReleaseQuery = { media?: LibraryFormat; pickedOnly?: boolean; cursor?: number; limit: number };
type Release = {
  id: number; title: string; provider: string; media: LibraryFormat; receivedAt: string;
  actions: {
    targetKind: LibraryFormat; targetId: number; title: string | null; href: string | null;
    purpose: "initial" | "upgrade" | "recovery" | "cross-seed"; decision?: DecisionSummary;
    status: "candidate" | "picked" | "cross-seeded" | "not-seeded"; seedOrdinal: { min: number; max: number } | null;
  }[];
};

export function releases(d: { page(input: ReleaseQuery): { items: Release[]; nextCursor: number | null } }, input: ReleaseQuery) {
  return d.page(input);
}

type Job = { id: number; status: string; hasError: boolean } | null;
type Feed = {
  id: string; provider: string; mediaType: string; lastPolledAt: string | null; lastSuccessAt: string | null;
  error: string | null; retryAt: string | null; gapSince: string | null; gapNote: string | null;
  gapDiagnostics: FeedGapDiagnostics | null;
};
type Configuration = { configured(): boolean };

function outcome(job: Job, failure: string) {
  return job && { jobId: job.id, status: job.status, error: job.hasError ? failure : null };
}

export function feedStatus(d: Configuration & {
  latestSync(): Job; latestMovieMatch(): Job; latestBookMatch(): Job; feeds(): Feed[];
}) {
  return {
    configured: d.configured(),
    intervalMinutes: INDEXER_FEED_INTERVAL_MS / 60_000,
    lastSync: outcome(d.latestSync(), "Feed sync failed; inspect the operation log."),
    lastMatch: outcome(d.latestMovieMatch(), "Release matching failed; inspect or retry the operation."),
    lastBookMatch: outcome(d.latestBookMatch(), "Book release matching failed; inspect or retry the operation."),
    feeds: d.feeds(),
  };
}

export function syncFeeds(d: Configuration & { enqueueSync(key: string, maxAttempts: number): number }) {
  if (!d.configured())
    throw new ApplicationError(-32602, "Configure Prowlarr or Torznab sources before polling indexer feeds");
  return { jobId: d.enqueueSync("rss-manual:" + randomUUID(), 3) };
}
