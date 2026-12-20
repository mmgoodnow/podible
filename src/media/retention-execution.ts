import type { Maintenance, Settings } from "../runtime/capabilities";
import { verifiedUsage } from "@podible/engine/retention";
import path from "node:path";
import type { JobRow } from "../app-types";
import { movieProjection, reconcileMovieView } from "../movies/publication";
import { RetentionService } from "./retention-service";
import { executeFileEviction, videoMount, type EvictionPolicy } from "./eviction";
import { retentionAdapters, retentionConfiguration, type RetentionAdapters } from "./retention-policy";
import { films, freshWatch, seasons } from "./library-pressure";
import { seasonPolicy } from "./season-policy";
import { holdings, holdingPolicy } from "./book-pressure";

function moviePolicy(repo: ConstructorParameters<typeof RetentionService>[0], id: string, adapters: RetentionAdapters): EvictionPolicy {
  const eviction = repo.retention.eviction(id);
  if (!eviction) throw new Error("Unknown eviction plan");
  const { plan } = eviction, configuration = retentionConfiguration(repo);
  const root = path.join(configuration.movies.managedRoot, "objects");
  const roots = { contentRoot: root, viewRoot: path.join(configuration.movies.managedRoot, "views", "plex", "movies"),
    serverViewRoot: configuration.movies.plexViewPath };
  const actionAdapters = retentionAdapters({ ...adapters, watchHistory: adapters.watchHistory ?? freshWatch });
  const service = new RetentionService(repo, actionAdapters);
  const target = repo.movies.target(plan.targetId), movie = target && repo.movies.movie(target.movie_id);
  if (!movie) throw new Error("Movie identity is unavailable");
  return {
    reservation: eviction, intentRevision: plan.intentRevision, intent: () => repo.retention.reconcileDemand(plan.id),
    mount: videoMount(repo,configuration.movies.managedRoot,"movies"), checkpoint: "retention", directory: ".podible-retention",
    afterCheckpoint: adapters.afterCheckpoint, observeDisk: adapters.observeDisk,
    reclaimableAllocation: actionAdapters.reclaimableAllocation,
    assertCurrent: () => repo.retention.assertEviction(plan.id),
    removalFence: effect => repo.retention.withEvictionFence(plan.id, effect),
    async retireView(_fence, active) { await reconcileMovieView(repo.movies, roots, active); },
    selectedEntries() {
      const selected = repo.movies.target(plan.targetId)?.active_version_id;
      return selected === plan.activeVersionId ? movieProjection(repo.movies, roots, plan.targetId, selected).entries : [];
    },
    safety: {
      kind: "independent", scope: "set",
      inventory: () => service.assertInventory(plan.targetId),
      seeds: objects => service.seedEvidence(plan.targetId, configuration.movies.managedRoot, objects),
      async playback() {
        const watch = await actionAdapters.watchHistory!({ tmdbId: movie.tmdbId, imdbId: movie.imdbId,
          plexUrl: configuration.movies.plexUrl, plexToken: configuration.movies.plexToken, plexSectionId: configuration.movies.plexSectionId });
        return watch.state === "watched" && watch.activePlayback === "none" &&
          verifiedUsage({ ...watch, history:[watch], now:adapters.now?.() ?? Date.now() });
      },
    },
    resource:{namespace:"movie-target",id:String(plan.targetId)},
    restore:present => repo.retention.restoreMovie(plan,present),
  };
}

type CleanupStores = Pick<Parameters<typeof executeFileEviction>[0], "repo"> &
  Pick<Parameters<typeof holdings>[0], "repo"> &
  Pick<Parameters<typeof seasons>[0], "repo"> & Pick<Parameters<typeof films>[0], "repo">;

type Cleanup = CleanupStores & Settings<"libraryRoot"> & Maintenance<"disk" | "proof" | "id"> & {
  itemServices?: import("./item-family").ItemServices;
  tvRetentionAdapters?: import("./tv-retention").TvRetentionAdapters;
};

export function runRetentionCleanup(ctx: Cleanup, job: JobRow, adapters: RetentionAdapters = {}) {
  return executeFileEviction(ctx, job, {
    afterCheckpoint: adapters.afterCheckpoint,
    sources: [
      {
        namespaces: ["tv-season", "tv-target"],
        pressure: () => seasons(ctx, job.id, ctx.tvRetentionAdapters),
        load: id => seasonPolicy(ctx.repo, id, ctx.tvRetentionAdapters),
      },
      {
        namespaces: ["movie-target"],
        pressure: () => films(ctx, job.id, adapters),
        load: id => moviePolicy(ctx.repo, id, adapters),
      },
      {
        namespaces: ["item"],
        pressure: () => holdings(ctx, job.id, adapters),
        load: id => holdingPolicy(ctx, id, adapters),
      },
    ],
  });
}
