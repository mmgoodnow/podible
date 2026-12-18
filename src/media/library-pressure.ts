import { relievePressure, type PressureGuard, type PressureSource } from "@podible/engine/retention";
import { requesterCount } from "@podible/engine/demand";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { assertWorkerActive, durableStep, type WorkerContext } from "../worker/context";
import { observeRecoveryMount } from "./recovery-filesystem";
import { observeRetentionDisk } from "./retention-filesystem";
import { movieRemoval, movieRetentionPage, retentionConfiguration, type RetentionAdapters } from "./retention-policy";
import { TvRetentionService } from "./tv-retention";

type RemoveMovie = (movie: { targetId: number; revision: number }, stillNeeded: PressureGuard) => Promise<void>;

function cursor(value: unknown) {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

function seasons(ctx: WorkerContext): PressureSource {
  const { repo, tvRetentionAdapters: adapters = {} } = ctx;
  const service = new TvRetentionService(repo, adapters);
  return {
    pending: device => repo.tvRetention.unfinishedOn(device),
    async observe() {
      const tv = repo.readSettings()?.tv;
      if (!tv?.managedRoot || !tv.plexViewPath || !tv.plexSectionId || !repo.tv.hasTargets() ||
          observeRecoveryMount(repo, tv.managedRoot, "tv").state !== "verified") return null;
      return (adapters.observeDisk ?? observeRetentionDisk)(path.join(tv.managedRoot,"objects"));
    },
    async audit(device) {
      const key = "tv-retention-pressure-cursor";
      const after = repo.getJsonState<{ targetId: number; seasonNumber: number }>(key);
      const page = repo.tvRetention.pressureCandidates(cursor(after?.targetId), cursor(after?.seasonNumber));
      const plans = [];
      for (const scope of page.scopes) {
        if (repo.testRequests.get("tv", scope.targetId)) continue;
        const audit = await service.audit(scope);
        assertWorkerActive(ctx);
        plans.push({
          key: `tv:${scope.targetId}:${scope.seasonNumber}`, eligible: audit.eligible,
          requests: requesterCount(repo.tv.episodeClaims(scope.targetId, audit.membership.episodeIds)),
          reclaimableBytes: audit.planReclaimableBytes, history: audit.watch.episodes,
          async commit(stillNeeded: PressureGuard) {
            const operationId = await durableStep(ctx, "tv-pressure:operation", () => ctx.maintenance?.id("pressure") ?? randomUUID());
            await durableStep(ctx, "tv-pressure:queue", async () => {
              if (!await stillNeeded(device) || repo.tvRetention.eviction(operationId)) return null;
              return service.evict({ ...scope, expectedRevision: audit.revision, operationId,
                reason: "Free disk space by removing a watched season" }, stillNeeded);
            });
          },
        });
      }
      repo.setJsonState(key, page.hasMore ? page.scopes.at(-1)! : null);
      return plans;
    },
  };
}

function films(ctx: WorkerContext, adapters: RetentionAdapters, remove: RemoveMovie): PressureSource {
  const { repo } = ctx;
  return {
    pending: device => repo.retention.unfinishedOn(device),
    async observe() {
      const movies = repo.readSettings()?.movies;
      if (!movies?.managedRoot || !movies.plexViewPath || !repo.movies.hasTargets()) return null;
      const { movies: { managedRoot } } = retentionConfiguration(repo);
      return (adapters.observeDisk ?? observeRetentionDisk)(path.join(managedRoot,"objects"));
    },
    async audit(device) {
      const key = "retention-pressure-cursor";
      const page = await movieRetentionPage(repo, adapters, device, { afterTargetId: cursor(repo.getJsonState(key)) });
      assertWorkerActive(ctx);
      if (page.nextAfterTargetId !== null) repo.setJsonState(key, page.nextAfterTargetId);
      return page.candidates.flatMap(row => {
        const revision = row.expectedRevision;
        if (revision === null || repo.testRequests.get("movie", row.targetId)) return [];
        return [{ ...movieRemoval(repo, device, row),
          commit: (guard: PressureGuard) => remove({ targetId: row.targetId, revision }, guard) }];
      });
    },
  };
}

// Storage admission does not grant removal rights. Books lack a consumption
// and seed-safety audit, so they deliberately supply no pressure source.
export async function runLibraryPressure(ctx: WorkerContext, movies: RetentionAdapters, removeMovie: RemoveMovie) {
  // TV queues its own executor. If this turn already committed its plan,
  // even a finished executor must prevent a second selection on restart.
  const queued = ctx.maintenance?.savedId("pressure");
  if (queued && ctx.repo.tvRetention.eviction(queued)) return;
  const settings = ctx.repo.readSettings();
  if (!settings) return;
  const snapshot = JSON.stringify(settings);
  await relievePressure([seasons(ctx), films(ctx, movies, removeMovie)], settings.retention.minimumFreeBytes, () => {
    assertWorkerActive(ctx);
    return JSON.stringify(ctx.repo.readSettings()) === snapshot;
  });
}
