import type { TvRepo } from "../tv/repo";
import type { MovieRepo } from "../movies/repo";
import type { RetentionRepo } from "./retention-repo";
import type { TvRetentionRepo } from "./tv-retention-repo";
import { auditPressurePage, type PressureSource } from "@podible/engine/retention";
import { requesterCount } from "@podible/engine/demand";
import path from "node:path";
import { observeRecoveryMount } from "./recovery-filesystem";
import { observeRetentionDisk } from "./retention-filesystem";
import { prepareMovieEviction, movieRemoval, movieRetentionTargets, inspectRetentionCandidate, retentionConfiguration, type RetentionAdapters } from "./retention-policy";
import { TvRetentionService, type TvRetentionAdapters } from "./tv-retention";

export { freshWatch } from "./retention-policy";

function cursor(value: unknown) {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

type PressureCursor<T> = {
  active(): void;
  testing(id: number): boolean;
  cursor(): T | null;
  advanceCursor(next: T | null): void;
};
type SeasonPressure = PressureCursor<{ targetId: number; seasonNumber: number }> & {
  pressureId(): string;
  repo: ConstructorParameters<typeof TvRetentionService>[0] & {
    tv: Pick<TvRepo, "hasTargets" | "episodeClaims">;
    tvRetention: Pick<TvRetentionRepo, "pressureCandidates">;
  };
};
type FilmPressure = PressureCursor<number> & {
  reserveFilm(plan: Parameters<RetentionRepo["queueEviction"]>[0]): void;
  repo: Parameters<typeof prepareMovieEviction>[0] & {
    movies: Pick<MovieRepo, "hasTargets">;
  };
};

export function seasons(ctx: SeasonPressure, job: number, adapters: TvRetentionAdapters = {}): PressureSource {
  const { repo } = ctx;
  const service = new TvRetentionService(repo, adapters);
  return {
    async observe() {
      const tv = repo.readSettings()?.tv;
      if (!tv?.managedRoot || !tv.plexViewPath || !tv.plexSectionId || !repo.tv.hasTargets() ||
          observeRecoveryMount(repo, tv.managedRoot, "tv").state !== "verified") return null;
      return (adapters.observeDisk ?? observeRetentionDisk)(path.join(tv.managedRoot,"objects"));
    },
    async audit(device) {
      const after = ctx.cursor();
      const page = repo.tvRetention.pressureCandidates(cursor(after?.targetId), cursor(after?.seasonNumber));
      return auditPressurePage(page.scopes, () => ctx.active(), async scope => {
        if (ctx.testing(scope.targetId)) return;
        const audit = await service.audit(scope);
        return {
          key: `tv:${scope.targetId}:${scope.seasonNumber}`, eligible: audit.eligible,
          items: audit.membership.episodeIds.map(id=>`tv:${scope.targetId}:${id}`),
          requests: requesterCount(repo.tv.episodeClaims(scope.targetId, audit.membership.episodeIds)),
          reclaimableBytes: audit.planReclaimableBytes, history: audit.watch.episodes,
          async commit(stillNeeded) {
            const operationId = ctx.pressureId();
            if (!await stillNeeded(device)) return;
            await service.evict({ ...scope, expectedRevision: audit.revision, operationId,
              reason: "Free disk space by removing a watched season" }, stillNeeded,job);
          },
        };
      }, () => ctx.advanceCursor(page.hasMore ? page.scopes.at(-1)! : null));
    },
  };
}

export function films(ctx: FilmPressure, adapters: RetentionAdapters): PressureSource {
  const { repo } = ctx;
  return {
    async observe() {
      const movies = repo.readSettings()?.movies;
      if (!movies?.managedRoot || !movies.plexViewPath || !repo.movies.hasTargets()) return null;
      const { movies: { managedRoot } } = retentionConfiguration(repo);
      return (adapters.observeDisk ?? observeRetentionDisk)(path.join(managedRoot,"objects"));
    },
    async audit(device) {
      const page = movieRetentionTargets(repo, { afterTargetId: cursor(ctx.cursor()) });
      return auditPressurePage(page, () => ctx.active(), async target => {
        if (ctx.testing(target.id)) return;
        const {candidate:row} = await inspectRetentionCandidate(repo,target.id,adapters);
        const revision = row.expectedRevision;
        if (revision === null) return;
        const ranked = movieRemoval(repo, device, row);
        return { ...ranked,
          async commit(stillNeeded) {
            const plan = await prepareMovieEviction(repo, { targetId: row.targetId, expectedRevision: revision,
              reason: "Free disk space by removing a watched movie", mode: "pressure", ranked: row }, adapters);
            if (!await stillNeeded(plan.device)) return;
            ctx.active();
            if (ctx.testing(row.targetId) || repo.movies.activeRequestCount(row.targetId) !== ranked.requests) return;
            ctx.reserveFilm(plan);
          },
        };
      }, () => { if (page.length) ctx.advanceCursor(page.at(-1)!.id); });
    },
  };
}
