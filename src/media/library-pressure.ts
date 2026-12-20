import { assertActive, type Lease } from "@podible/application/capabilities";
import { type Maintenance, type Stores } from "../runtime/capabilities";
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

type PressureCursor = Stores<"getJsonState" | "setJsonState" | "testRequests">;
type SeasonPressure = PressureCursor & Maintenance<"id"> & { readonly repo: ConstructorParameters<typeof TvRetentionService>[0] };
type FilmPressure = PressureCursor & Lease & { readonly repo: Parameters<typeof prepareMovieEviction>[0] };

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
      const key = "tv-retention-pressure-cursor";
      const after = repo.getJsonState<{ targetId: number; seasonNumber: number }>(key);
      const page = repo.tvRetention.pressureCandidates(cursor(after?.targetId), cursor(after?.seasonNumber));
      return auditPressurePage(page.scopes, () => assertActive(ctx), async scope => {
        if (repo.testRequests.get("tv", scope.targetId)) return;
        const audit = await service.audit(scope);
        return {
          key: `tv:${scope.targetId}:${scope.seasonNumber}`, eligible: audit.eligible,
          items: audit.membership.episodeIds.map(id=>`tv:${scope.targetId}:${id}`),
          requests: requesterCount(repo.tv.episodeClaims(scope.targetId, audit.membership.episodeIds)),
          reclaimableBytes: audit.planReclaimableBytes, history: audit.watch.episodes,
          async commit(stillNeeded) {
            const operationId = ctx.maintenance!.id("pressure");
            if (!await stillNeeded(device)) return;
            await service.evict({ ...scope, expectedRevision: audit.revision, operationId,
              reason: "Free disk space by removing a watched season" }, stillNeeded,job);
          },
        };
      }, () => repo.setJsonState(key, page.hasMore ? page.scopes.at(-1)! : null));
    },
  };
}

export function films(ctx: FilmPressure, job: number, adapters: RetentionAdapters): PressureSource {
  const { repo } = ctx;
  return {
    async observe() {
      const movies = repo.readSettings()?.movies;
      if (!movies?.managedRoot || !movies.plexViewPath || !repo.movies.hasTargets()) return null;
      const { movies: { managedRoot } } = retentionConfiguration(repo);
      return (adapters.observeDisk ?? observeRetentionDisk)(path.join(managedRoot,"objects"));
    },
    async audit(device) {
      const key = "retention-pressure-cursor";
      const page = movieRetentionTargets(repo, { afterTargetId: cursor(repo.getJsonState(key)) });
      return auditPressurePage(page, () => assertActive(ctx), async target => {
        if (repo.testRequests.get("movie", target.id)) return;
        const {candidate:row} = await inspectRetentionCandidate(repo,target.id,adapters);
        const revision = row.expectedRevision;
        if (revision === null) return;
        return { ...movieRemoval(repo, device, row),
          async commit(stillNeeded) {
            const plan = await prepareMovieEviction(repo, { targetId: row.targetId, expectedRevision: revision,
              reason: "Free disk space by removing a watched movie", mode: "pressure" }, adapters);
            if (!await stillNeeded(plan.device)) return;
            assertActive(ctx);
            repo.retention.queueEviction(plan, () => job);
          },
        };
      }, () => { if (page.length) repo.setJsonState(key, page.at(-1)!.id); });
    },
  };
}
