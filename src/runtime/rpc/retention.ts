import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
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

export function bindings(db: Database, jobs: JobStore, adapters: RetentionAdapters = {}) {
  const config = settings(db);
  const loss = contentLoss(db, jobs);
  const presence = retention(db, jobs.writeFence(db));
  const film = movies(db);
  const reads = {
    readSettings: config.readSettings.bind(config),
    getJsonState: config.getJsonState.bind(config),
    retentionInventory: retentionInventory(db),
    contentLoss: { fileIds: loss.fileIds.bind(loss) },
    movies: {
      target: film.target.bind(film),
      targets: film.targets.bind(film),
      movie: film.movie.bind(film),
      activeRequestCount: film.activeRequestCount.bind(film),
    },
    retention: {
      get: presence.get.bind(presence),
      retiredFileIds: presence.retiredFileIds.bind(presence),
      seedDownloads: presence.seedDownloads.bind(presence),
      lastRequestAt: presence.lastRequestAt.bind(presence),
    },
  };
  const eviction = {
    ...reads, createJob: jobs.createJob.bind(jobs),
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
