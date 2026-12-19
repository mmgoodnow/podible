import path from "node:path";
import type { JobRow } from "../app-types";
import type { WorkerContext } from "../worker/context";
import { movieProjection, reconcileMovieView } from "../movies/publication";
import { RetentionService } from "./retention-service";
import { executeFileEviction, videoMount, type EvictionPolicy } from "./eviction";
import { retentionAdapters, retentionConfiguration, type RetentionAdapters } from "./retention-policy";
import { films, freshWatch, seasons } from "./library-pressure";
import { seasonPolicy } from "./season-policy";
import { books, bookPolicy } from "./book-pressure";

function moviePolicy(ctx: WorkerContext, id: string, adapters: RetentionAdapters): EvictionPolicy {
  const repo = ctx.repo, eviction = repo.retention.eviction(id);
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
    mount: videoMount(ctx,configuration.movies.managedRoot,"movies"), checkpoint: "retention", directory: ".podible-retention",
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
      async inventory() {
        const detail = await service.audit({ namespace: "movie-target", id: String(plan.targetId) }, { wholeResource: true });
        if (detail.activeAcquisitions !== 0 || detail.files.some((file) => file.presence === "unknown" ||
            (file.presence === "present" && file.references !== "verified-unshared"))) throw new Error("Retention file or acquisition evidence changed");
        if (detail.watch.state !== "watched" || detail.watch.coverage !== "global-all-users" || detail.watch.activePlayback !== "none" ||
            !detail.watch.playCount || !detail.watch.lastViewedAt) throw new Error("Retention watch or playback evidence is no longer eligible");
      },
      seeds: objects => service.seedEvidence(plan.targetId, configuration.movies.managedRoot, objects),
      async playback() {
        const watch = await actionAdapters.watchHistory!({ tmdbId: movie.tmdbId, imdbId: movie.imdbId,
          plexUrl: configuration.movies.plexUrl, plexToken: configuration.movies.plexToken, plexSectionId: configuration.movies.plexSectionId });
        return watch.state === "watched" && watch.coverage === "global-all-users" && watch.activePlayback === "none" &&
          Number.isSafeInteger(watch.playCount) && (watch.playCount ?? 0) > 0 && Number.isFinite(Date.parse(watch.lastViewedAt ?? ""));
      },
    },
    resource:{namespace:"movie-target",id:String(plan.targetId)},
    restore:present => repo.retention.restoreMovie(plan,present),
  };
}

export function runRetentionCleanup(ctx: WorkerContext, job: JobRow, adapters: RetentionAdapters = {}) {
  return executeFileEviction(ctx, job, {
    afterCheckpoint: adapters.afterCheckpoint,
    sources: [
      {
        namespaces: ["tv-season", "tv-target"],
        pressure: () => seasons(ctx, job.id),
        load: id => seasonPolicy(ctx, id, ctx.tvRetentionAdapters),
      },
      {
        namespaces: ["movie-target"],
        pressure: () => films(ctx, job.id, adapters),
        load: id => moviePolicy(ctx, id, adapters),
      },
      {
        namespaces: ["item"],
        pressure: () => books(ctx, job.id, adapters),
        load: id => bookPolicy(ctx, id, adapters),
      },
    ],
  });
}
