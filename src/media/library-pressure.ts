import { chooseRemoval, underPressure, type RemovalOption } from "@podible/engine/retention";
import { requesterCount } from "@podible/engine/demand";
import { randomUUID } from "node:crypto";
import { assertWorkerActive, durableStep, type WorkerContext } from "../worker/context";
import { observeRecoveryMount } from "./recovery-filesystem";
import { observeRetentionDisk } from "./retention-filesystem";
import { movieRemoval, previewRetention, type RetentionAdapters } from "./retention-policy";
import { TvRetentionService } from "./tv-retention";
import type { TvRetentionAudit } from "./tv-retention-types";

type Movie = { media: "movie"; targetId: number; revision: number };
type Choice = RemovalOption & (Movie | { media: "tv"; audit: TvRetentionAudit });
type Guard = (device: string) => Promise<boolean>;

function cursor(value: unknown) {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

// Books participate in capacity admission but have no deletion adapter: a
// reading position alone cannot prove consumption, ownership or seed safety.
export async function runLibraryPressure(ctx: WorkerContext, movies: RetentionAdapters,
  removeMovie: (movie: Movie, stillNeeded: Guard) => Promise<void>) {
  const { repo, tvRetentionAdapters: tv = {} } = ctx;
  const settings = repo.readSettings();
  if (!settings) return;
  const options: Choice[] = [];
  const active = () => assertWorkerActive(ctx);
  const unchanged = () => JSON.stringify(repo.readSettings()) === JSON.stringify(settings);
  const pending = (device: string) => repo.retention.unfinishedOn(device) || repo.tvRetention.unfinishedOn(device);
  const tvRoot = settings.tv.managedRoot;
  const pressuredDevice = async (media: Choice["media"]) => {
    active();
    if (!unchanged()) return null;
    if (media === "tv" && observeRecoveryMount(repo, tvRoot, "tv").state !== "verified") return null;
    const observer = (media === "tv" ? tv : movies).observeDisk ?? observeRetentionDisk;
    const disk = await observer(media === "tv" ? tvRoot : settings.movies.managedRoot);
    active();
    return disk.state === "known" && underPressure(disk.availableBytes, settings.retention.minimumFreeBytes)
      ? disk.device : null;
  };
  const service = new TvRetentionService(repo, tv);
  if (tvRoot && settings.tv.plexViewPath && settings.tv.plexSectionId && repo.tv.hasTargets()) {
    const device = await pressuredDevice("tv");
    if (device && !pending(device)) {
      const key = "tv-retention-pressure-cursor";
      const after = repo.getJsonState<{ targetId: number; seasonNumber: number }>(key);
      const page = repo.tvRetention.pressureCandidates(cursor(after?.targetId), cursor(after?.seasonNumber));
      for (const scope of page.scopes) {
        if (repo.testRequests.get("tv", scope.targetId)) continue;
        const audit = await service.audit(scope);
        active();
        options.push({ media: "tv", audit, key: `tv:${scope.targetId}:${scope.seasonNumber}`, device,
          eligible: audit.eligible, requests: requesterCount(repo.tv.episodeClaims(scope.targetId, audit.membership.episodeIds)),
          reclaimableBytes: audit.planReclaimableBytes, history: audit.watch.episodes });
      }
      repo.setJsonState(key, page.hasMore ? page.scopes.at(-1)! : null);
    }
  }
  if (settings.movies.managedRoot && settings.movies.plexViewPath && repo.movies.hasTargets()) {
    const key = "retention-pressure-cursor";
    const preview = await previewRetention(repo, movies, { afterTargetId: cursor(repo.getJsonState(key)) });
    active();
    const device = preview.disk.device;
    if (device && preview.pressure && !pending(device)) {
      for (const row of preview.candidates) {
        if (row.expectedRevision === null || repo.testRequests.get("movie", row.targetId)) continue;
        options.push({ ...movieRemoval(repo, device, row), revision: row.expectedRevision });
      }
      if (preview.nextAfterTargetId !== null) repo.setJsonState(key, preview.nextAfterTargetId);
    }
  }

  // One plan per device. Queued work is not free space: require completion
  // and a new observation before spending that budget again.
  for (const device of new Set(options.map(option => option.device))) {
    const chosen = chooseRemoval(device, options);
    if (!chosen) continue;
    const stillNeeded: Guard = async actual =>
      actual === device && await pressuredDevice(chosen.media) === device && unchanged() && !pending(device);
    if (!await stillNeeded(device)) continue;
    if (chosen.media === "movie") {
      await removeMovie(chosen, stillNeeded);
    } else {
      const operationId = await durableStep(ctx, "tv-pressure:operation", () => ctx.maintenance?.id("pressure") ?? randomUUID());
      await durableStep(ctx, "tv-pressure:queue", async () => {
        if (!await stillNeeded(device) || repo.tvRetention.eviction(operationId)) return null;
        return service.evict({ ...chosen.audit.season, expectedRevision: chosen.audit.revision, operationId,
          reason: "Free disk space by removing a watched season" }, stillNeeded);
      });
    }
  }
}
