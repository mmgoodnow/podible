import path from "node:path";
import type { JobRow } from "../app-types";
import { assertWorkerActive, type WorkerContext } from "../worker/context";
import { movieProjection, reconcileMovieView } from "../movies/publication";
import { createPlexWatchHistoryReader } from "./plex-watch-history";
import { RetentionService } from "./retention-service";
import { executeFileEviction, videoMount, type EvictionPolicy } from "./eviction";
import { prepareMovieEviction, retentionAdapters, retentionConfiguration, type RetentionAdapters } from "./retention-policy";
import { runLibraryPressure } from "./library-pressure";
import { seasonPolicy } from "./season-policy";
import { bookPolicy } from "./book-pressure";

const freshWatch = createPlexWatchHistoryReader({ cacheTtlMs: 0 });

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
    presentField: "verifiedPresentObjectIds",
    supersede({ present, absent }) {
      repo.retention.supersedeEviction(plan.id, { verifiedPresentObjectIds: present, verifiedAbsentObjectIds: absent });
    },
    finish(absent, receipt) {
      repo.retention.finishEviction(plan.id, { ...receipt, verifiedAbsentObjectIds: absent });
    },
  };
}

export function runRetentionCleanup(ctx: WorkerContext, job: JobRow, adapters: RetentionAdapters = {}) {
  const season = (id:string) => seasonPolicy(ctx,id,ctx.tvRetentionAdapters);
  return executeFileEviction(ctx, job, {
    sources: new Map<string,(id:string)=>EvictionPolicy>([
      ["movie-target", id => moviePolicy(ctx,id,adapters)],
      ["item", id => bookPolicy(ctx,id,adapters)],
      ["tv-season", season], ["tv-target", season],
    ]),
    afterCheckpoint: adapters.afterCheckpoint,
    reserve: () => runLibraryPressure(ctx, job.id, adapters, async (candidate, stillNeeded) => {
      const plan = await prepareMovieEviction(ctx.repo, { targetId: candidate.targetId, expectedRevision: candidate.revision,
        reason: "Free disk space by removing a watched movie", mode: "pressure" },
      { ...adapters, watchHistory: adapters.watchHistory ?? freshWatch });
      if (!await stillNeeded(plan.device)) return;
      assertWorkerActive(ctx);
      ctx.repo.retention.queueEviction(plan, () => job.id);
    }),
  });
}
