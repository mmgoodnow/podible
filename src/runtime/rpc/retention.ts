import { stateReads } from "./shared-inputs";
import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { contentLoss, retention } from "../persistence/lifecycle";
import { retentionInventory } from "../persistence/queries";
import { movies } from "../persistence/video";
import type { output } from "zod";
import { auditMovie, evictMovie, previewMovies, retentionStatus } from "../../application/retention";
import { previewRetention, queueMovieEviction, retentionAdapters, type RetentionAdapters } from "../../media/retention-policy";
import {
  RetentionResourceNotFoundError, RetentionService, type RetentionResourceDetail, type retentionStatusSchema,
} from "../../media/retention-service";
import { retentionRouter } from "../../rpc/retention-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: LibraryStore, adapters: RetentionAdapters = {}) {
  const presence = retention(db, jobs.writeFence(db));
  const reads = {
    ...stateReads(db),
    retentionInventory: retentionInventory(db),
    contentLoss: methods(contentLoss(db, jobs), "fileIds"),
    movies: methods(movies(db), "target", "targets", "movie", "activeRequestCount", "publicationViewRows"),
    retention: methods(presence, "get", "retiredFileIds", "seedDownloads", "lastRequestAt"),
  };
  const eviction = {
    ...reads, schedule: jobs.schedule.bind(jobs),
    retention: { ...reads.retention, queueEviction: presence.queueEviction.bind(presence) },
  };
  const { routes } = retentionRouter;
  const inspector = () => new RetentionService(reads, retentionAdapters(adapters));
  return [
    bind(routes.status, retentionStatus<output<typeof retentionStatusSchema>>, () => ({
      inspectPage: page => inspector().status(page),
    })),
    bind(routes.audit, auditMovie<RetentionResourceDetail>, () => ({
      async inspect(key) {
        try { return await inspector().audit(key); }
        catch (error) {
          if (error instanceof RetentionResourceNotFoundError) return null;
          throw error;
        }
      },
    })),
    bind(routes.preview, previewMovies, () => ({ preview: input => previewRetention(reads, adapters, input) })),
    bind(routes.evict, evictMovie, () => ({ revalidateAndQueue: input => queueMovieEviction(eviction, input, adapters) })),
  ];
}
