import type { Database } from "bun:sqlite";
import { catalog } from "../persistence/books";
import { activityReads } from "../persistence/queries";
import { crossSeed } from "../persistence/transfers";
import { movies, tv } from "../persistence/video";
import { reuseId, reusePayload } from "@podible/application/reuse-command";
import type { ReuseIncident, ReuseItem } from "../../application/activity-reuse-incident";
import type { LibraryStore } from "../../db/library-store";
import { crossSeedOffer } from "../persistence/engine-seed";
import { reuseFailure, type ReuseFailure } from "@podible/application/reuse-failure";
import type { CrossSeedScope } from "../../media/cross-seed-state";

export function bindIncidents(db: Database, jobs: LibraryStore) {
  const books = catalog(db, jobs);
  const film = movies(db);
  const shows = tv(db);
  const activity = activityReads(db);
  const seeds = crossSeed(db);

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

  function readIncident(owner: number | { id: string; failure: string | null }, raw: string | null,
    prowlarr: string, label: (value: string) => string): ReuseIncident | null {
    try {
      const { operationId } = reusePayload.parse(JSON.parse(raw ?? "{}"));
      const receipt = seeds.seedReceipt(operationId);
      if (!receipt || receipt.command.operationId !== operationId) return null;
      let failure: ReuseFailure | null = null;
      if (typeof owner === "number") {
        if (receipt.jobId !== owner) return null;
        try { failure = jobs.activityReuseFailure(owner); } catch { /* Missing historical evidence. */ }
      } else {
        if (receipt.jobId !== undefined || owner.id !== reuseId(operationId)) return null;
        failure = reuseFailure(owner.failure);
      }
      const { command } = receipt;
      const item = "scope" in command ? reuseTitle(command.scope, label) : null;
      if (!failure || failure.stage === "inventory") return { item, failure };
      let provider = "", viaProwlarr = false;
      try {
        if ("offer" in command) provider = label(command.offer.release.provider);
        else {
          const offer = "listing" in command ? command.listing : crossSeedOffer(db, command);
          if (!receipt.offerKey || receipt.offerKey === offer.key) {
            provider = label(offer.provider);
            const url = new URL(offer.url), base = new URL(prowlarr);
            viaProwlarr = url.origin === base.origin && url.pathname.startsWith(base.pathname.replace(/\/+$/, "") + "/");
          }
        }
      } catch { /* An expired offer need not hide a known failed step. */ }
      return { item, failure: { stage: "metainfo", provider, viaProwlarr, httpStatus: failure.httpStatus } };
    } catch { return null; }
  }
  return { reuseTitle, readIncident };
}
