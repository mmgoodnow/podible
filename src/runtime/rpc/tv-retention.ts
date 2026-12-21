import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { retention, tvRetention } from "../persistence/lifecycle";
import { tv } from "../persistence/video";
import { auditSeason, evictSeason, previewSeasons } from "../../application/tv-retention";
import { TvRetentionService, type TvRetentionAdapters } from "../../media/tv-retention";
import { tvRetentionRouter } from "../../rpc/tv-retention-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: JobStore, adapters: TvRetentionAdapters = {}) {
  const config = settings(db);
  const presence = retention(db);
  const journal = tvRetention(db, jobs.writeFence(db));
  const shows = tv(db);
  const service = new TvRetentionService({
    readSettings: config.readSettings.bind(config),
    getJsonState: config.getJsonState.bind(config),
    createJob: jobs.createJob.bind(jobs),
    tvRetention: {
      inventory: journal.inventory.bind(journal),
      selected: journal.selected.bind(journal),
      eviction: journal.eviction.bind(journal),
      queue: journal.queue.bind(journal),
      demandChanged: journal.demandChanged.bind(journal),
      assert: journal.assert.bind(journal),
      withFence: journal.withFence.bind(journal),
      restoreSelection: journal.restoreSelection.bind(journal),
    },
    tv: { target: shows.target.bind(shows), publicationViewRows: shows.publicationViewRows.bind(shows) },
    retention: { get: presence.get.bind(presence) },
  }, adapters);
  const { routes } = tvRetentionRouter;
  return [
    bind(routes.audit, auditSeason, () => ({ audit: season => service.audit(season) })),
    bind(routes.preview, previewSeasons, () => ({ preview: input => service.preview(input) })),
    bind(routes.evict, evictSeason, () => ({ revalidateAndQueue: input => service.evict(input) })),
  ];
}
