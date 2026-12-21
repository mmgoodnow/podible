import { z } from "zod";
import type { ReuseIncident, ReuseItem } from "../../application/activity-reuse-incident";
import type { JobStore } from "../../db/job-store";
import type { ActivityReads } from "../../activity-reads";
import type { BookCatalog } from "../../library/book-catalog";
import { crossSeedOffer } from "../../media/cross-seed";
import { crossSeedCommandSchema, type CrossSeedScope, type CrossSeedRepo } from "../../media/cross-seed-state";
import type { MovieRepo } from "../../movies/repo";
import type { TvRepo } from "../../tv/repo";

const payload = z.object({ operationId: z.uuid() }).strict();

export type IncidentSources = Parameters<typeof crossSeedOffer>[0] & Pick<JobStore, "activityReuseFailure"> & {
  activityReads: Pick<ActivityReads, "tvTitle">;
  catalog: Pick<BookCatalog, "getBook">;
  tv: Pick<TvRepo, "target" | "availableEpisodeCount">;
  movies: Pick<MovieRepo, "target" | "movie">;
  crossSeed: Pick<CrossSeedRepo, "receipt">;
};

export function reuseTitle(sources: IncidentSources, scope: CrossSeedScope, label: (value: string) => string): ReuseItem {
  if (scope.media === "tv") {
    const target = sources.tv.target(scope.targetId);
    if (!target) return null;
    const title = sources.activityReads.tvTitle(target.entry_id);
    return { media: "tv", entryId: target.entry_id, title: title && label(title),
      available: sources.tv.availableEpisodeCount(target.entry_id) > 0 };
  }
  if (scope.media === "movie") {
    const target = sources.movies.target(scope.targetId);
    const movie = target ? sources.movies.movie(target.movie_id) : null;
    return movie ? { media: "movie", tmdbId: movie.tmdbId, title: label(movie.title) } : null;
  }
  const book = sources.catalog.getBook(scope.targetId);
  return book ? { media: "book", id: scope.targetId, title: label(book.title) } : null;
}

export function readIncident(sources: IncidentSources, jobId: number, raw: string | null,
  prowlarr: string, label: (value: string) => string): ReuseIncident | null {
  try {
    const { operationId } = payload.parse(JSON.parse(raw ?? "{}"));
    const receipt = sources.crossSeed.receipt(operationId);
    if (!receipt || receipt.jobId !== jobId || receipt.command.operationId !== operationId) return null;
    const command = crossSeedCommandSchema.parse(receipt.command);
    const item = reuseTitle(sources, command.scope, label);
    let failure = null;
    try { failure = sources.activityReuseFailure(jobId); } catch { /* Missing evidence cannot establish the failing step. */ }
    if (!failure) return { item, failure: null };
    if (failure.stage === "inventory") return { item, failure: { stage: "inventory" } };
    const offer = crossSeedOffer(sources, command);
    let viaProwlarr = false;
    try {
      const url = new URL(offer.url), base = new URL(prowlarr);
      viaProwlarr = url.origin === base.origin && url.pathname.startsWith(base.pathname.replace(/\/+$/, "") + "/");
    } catch { /* No known proxy. */ }
    return { item, failure: { stage: "metainfo", provider: label(offer.provider), viaProwlarr, httpStatus: failure.httpStatus } };
  } catch { return null; }
}
