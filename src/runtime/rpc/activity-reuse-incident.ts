import type { Database } from "bun:sqlite";
import { catalog } from "../persistence/books";
import { selections } from "../persistence/lifecycle";
import { activityReads } from "../persistence/queries";
import { crossSeed, releaseInbox } from "../persistence/transfers";
import { movies, tv } from "../persistence/video";
import { z } from "zod";
import type { ReuseIncident, ReuseItem } from "../../application/activity-reuse-incident";
import type { JobStore } from "../../db/job-store";
import { crossSeedOffer } from "../../media/cross-seed";
import { crossSeedCommandSchema, type CrossSeedScope } from "../../media/cross-seed-state";

const payload = z.object({ operationId: z.uuid() }).strict();

export function bindIncidents(db: Database, jobs: JobStore) {
  const books = catalog(db, jobs);
  const film = movies(db);
  const shows = tv(db);
  const activity = activityReads(db);
  const seeds = crossSeed(db);
  const copies = selections(db);
  const inbox = releaseInbox(db);
  const offers = {
    selections: { copy: copies.copy.bind(copies) },
    releaseInbox: { entries: inbox.entries.bind(inbox) },
  };

  function reuseTitle(scope: CrossSeedScope, label: (value: string) => string): ReuseItem {
    if (scope.media === "tv") {
      const target = shows.target(scope.targetId);
      if (!target) return null;
      const title = activity.tvTitle(target.entry_id);
      return { media: "tv", entryId: target.entry_id, title: title && label(title),
        available: shows.availableEpisodeCount(target.entry_id) > 0 };
    }
    if (scope.media === "movie") {
      const target = film.target(scope.targetId);
      const movie = target ? film.movie(target.movie_id) : null;
      return movie ? { media: "movie", tmdbId: movie.tmdbId, title: label(movie.title) } : null;
    }
    const book = books.getBook(scope.targetId);
    return book ? { media: "book", id: scope.targetId, title: label(book.title) } : null;
  }

  function readIncident(jobId: number, raw: string | null,
    prowlarr: string, label: (value: string) => string): ReuseIncident | null {
    try {
      const { operationId } = payload.parse(JSON.parse(raw ?? "{}"));
      const receipt = seeds.receipt(operationId);
      if (!receipt || receipt.jobId !== jobId || receipt.command.operationId !== operationId) return null;
      const command = crossSeedCommandSchema.parse(receipt.command);
      const item = reuseTitle(command.scope, label);
      let failure = null;
      try { failure = jobs.activityReuseFailure(jobId); } catch { /* Missing evidence cannot establish the failing step. */ }
      if (!failure) return { item, failure: null };
      if (failure.stage === "inventory") return { item, failure: { stage: "inventory" } };
      const offer = crossSeedOffer(offers, command);
      let viaProwlarr = false;
      try {
        const url = new URL(offer.url), base = new URL(prowlarr);
        viaProwlarr = url.origin === base.origin && url.pathname.startsWith(base.pathname.replace(/\/+$/, "") + "/");
      } catch { /* No known proxy. */ }
      return { item, failure: { stage: "metainfo", provider: label(offer.provider), viaProwlarr, httpStatus: failure.httpStatus } };
    } catch { return null; }
  }
  return { reuseTitle, readIncident };
}
