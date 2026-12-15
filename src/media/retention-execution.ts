import { ownsMaintenance } from "../worker/maintenance-operation";
import path from "node:path";
import { z } from "zod";
import type { JobRow } from "../app-types";
import { durableStep, type WorkerContext } from "../worker/context";
import { movieProjection, reconcileMovieView } from "../movies/publication";
import { createPlexWatchHistoryReader } from "./plex-watch-history";
import { RetentionService } from "./retention-service";
import { executeFileEviction } from "./eviction";
import { prepareMovieEviction, retentionAdapters, retentionConfiguration, type RetentionAdapters } from "./retention-policy";
import type { RetentionEviction } from "./retention-policy-types";
import { runLibraryPressure } from "./library-pressure";

const freshWatch = createPlexWatchHistoryReader({ cacheTtlMs: 0 });

async function executeEviction(ctx: WorkerContext, input: RetentionEviction, adapters: RetentionAdapters) {
  const repo = ctx.repo, eviction = repo.retention.eviction(input.id);
  if (!eviction) throw new Error("Unknown eviction plan");
  const { plan } = eviction, configuration = retentionConfiguration(repo);
  const root = path.join(configuration.movies.managedRoot, "objects");
  const roots = { contentRoot: root, viewRoot: path.join(configuration.movies.managedRoot, "views", "plex", "movies"),
    serverViewRoot: configuration.movies.plexViewPath };
  const actionAdapters = retentionAdapters({ ...adapters, watchHistory: adapters.watchHistory ?? freshWatch });
  const service = new RetentionService(repo, actionAdapters);
  const target = repo.movies.target(plan.targetId), movie = target && repo.movies.movie(target.movie_id);
  if (!movie) throw new Error("Movie identity is unavailable");
  await executeFileEviction(ctx, eviction, {
    root: configuration.movies.managedRoot, view: "movies", checkpoint: "retention", directory: ".podible-retention",
    afterCheckpoint: adapters.afterCheckpoint, observeDisk: adapters.observeDisk,
    reclaimableAllocation: actionAdapters.reclaimableAllocation,
    assertCurrent: () => repo.retention.assertEviction(plan.id),
    removalFence: effect => repo.retention.withEvictionFence(plan.id, effect),
    supersedingRevision() {
      const demand = repo.retention.reconcileDemand(plan.id);
      return demand?.desiredPresence === "present" && demand.revision > plan.intentRevision ? demand.revision : null;
    },
    async retireView(_fence, active) { await reconcileMovieView(repo.movies, roots, active); },
    selectedEntries() {
      const selected = repo.movies.target(plan.targetId)?.active_version_id;
      return selected === plan.activeVersionId ? movieProjection(repo.movies, roots, plan.targetId, selected).entries : [];
    },
    async revalidate(_file, proofs) {
      const detail = await service.audit({ namespace: "movie-target", id: String(plan.targetId) }, { wholeResource: true });
      if (detail.activeAcquisitions !== 0 || detail.files.some((file) => file.presence === "unknown" ||
          (file.presence === "present" && file.references !== "verified-unshared"))) throw new Error("Retention file or acquisition evidence changed");
      if (detail.watch.state !== "watched" || detail.watch.coverage !== "global-all-users" || detail.watch.activePlayback !== "none" ||
          !detail.watch.playCount || !detail.watch.lastViewedAt) throw new Error("Retention watch or playback evidence is no longer eligible");
      const seeding = await service.seedEvidence(plan.targetId, configuration.movies.managedRoot, plan.files.map((file) => ({
        canonicalPath: path.join(root, file.relativePath), device: file.device, inode: file.inode, sizeBytes: file.sizeBytes,
        allocatedBytes: file.allocatedBytes, linkCount: 1, ctimeNs: file.ctimeNs, mtimeNs: file.mtimeNs,
        sha256: proofs.get(file.id)!,
      })));
      if (seeding.state !== "verified-independent-seed-store") throw new Error("Independent seed-store evidence is no longer verified");
      // Seed hashing can take minutes. Playback must be observed after that work,
      // not inherited from the earlier audit's history observation.
      const watch = await actionAdapters.watchHistory!({ tmdbId: movie.tmdbId, imdbId: movie.imdbId,
        plexUrl: configuration.movies.plexUrl, plexToken: configuration.movies.plexToken, plexSectionId: configuration.movies.plexSectionId });
      if (watch.state !== "watched" || watch.coverage !== "global-all-users" || watch.activePlayback !== "none" ||
          !Number.isSafeInteger(watch.playCount) || (watch.playCount ?? 0) < 1 || !watch.lastViewedAt || !Number.isFinite(Date.parse(watch.lastViewedAt)))
        throw new Error("Fresh post-hash watch or playback evidence is no longer eligible");
    },
    restoredIds: result => z.object({ verifiedPresentObjectIds: z.array(z.string().uuid()) }).parse(result).verifiedPresentObjectIds,
    supersede({ present, absent }) {
      repo.retention.supersedeEviction(plan.id, { verifiedPresentObjectIds: present, verifiedAbsentObjectIds: absent });
    },
    finish(absent, before, after) {
      repo.retention.finishEviction(plan.id, {
        outcome: "evicted", verifiedAbsentObjectIds: absent, diskBefore: before, diskAfter: after,
        observedAvailableDeltaBytes: before.availableBytes !== null && after.availableBytes !== null
          ? after.availableBytes - before.availableBytes : null,
        attributedFreedBytes: null,
        reason: "Measured filesystem availability; concurrent volume activity prevents attributing the delta to this eviction alone.",
      });
    },
  });
}

export async function runRetentionCleanup(ctx: WorkerContext, job: JobRow, adapters: RetentionAdapters = {}): Promise<"done"> {
  if (!ownsMaintenance(ctx)) throw new Error("Retention cleanup requires durable execution");
  const payload = z.object({ evictionId: z.string().uuid().optional() }).strict().parse(JSON.parse(job.payload_json ?? "{}"));
  if (payload.evictionId) {
    const eviction = ctx.repo.retention.eviction(payload.evictionId);
    if (!eviction || eviction.jobId !== job.id) throw new Error("Unknown retention execution intent");
    await executeEviction(ctx, eviction, adapters); return "done";
  }
  const existing = ctx.repo.retention.evictions(job.id);
  for (const eviction of existing) await executeEviction(ctx, eviction, adapters);
  if (existing.length) return "done";
  await runLibraryPressure(ctx, adapters, async (candidate, stillNeeded) => {
    const eviction = await durableStep(ctx, "retention:plan:0", async () => {
      const plan = await prepareMovieEviction(ctx.repo, { targetId: candidate.targetId, expectedRevision: candidate.revision,
        reason: "Free disk space by removing a watched movie", mode: "pressure" },
      { ...adapters, watchHistory: adapters.watchHistory ?? freshWatch });
      if (!await stillNeeded(plan.device)) return null;
      return ctx.repo.retention.queueEviction(plan, () => job.id);
    });
    if (!eviction) return;
    await adapters.afterCheckpoint?.("intent-committed");
    await executeEviction(ctx, eviction, adapters);
  });
  return "done";
}
