import { stateReads } from "./shared-inputs";
import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { retention, tvRetention } from "../persistence/lifecycle";
import { tv } from "../persistence/video";
import { auditSeason, evictSeason, previewSeasons } from "../../application/tv-retention";
import { TvRetentionService, type TvRetentionAdapters } from "../../media/tv-retention";
import { tvRetentionRouter } from "../../rpc/tv-retention-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: LibraryStore, adapters: TvRetentionAdapters = {}) {
  const service = new TvRetentionService({
    ...stateReads(db),
    schedule: jobs.schedule.bind(jobs),
    tvRetention: methods(tvRetention(db, jobs.writeFence(db)), "inventory", "selected", "eviction", "queue", "demandChanged", "assert",
        "withFence", "restoreSelection"),
    tv: methods(tv(db), "target", "publicationViewRows"),
    retention: methods(retention(db), "get"),
  }, adapters);
  const { routes } = tvRetentionRouter;
  return [
    bind(routes.audit, auditSeason, () => ({ audit: season => service.audit(season) })),
    bind(routes.preview, previewSeasons, () => ({ preview: input => service.preview(input) })),
    bind(routes.evict, evictSeason, () => ({ revalidateAndQueue: input => service.evict(input) })),
  ];
}
