import { ownsMaintenance } from "../worker/maintenance-operation";
import path from "node:path";
import { z } from "zod";
import type { JobRow } from "../app-types";
import type { WorkerContext } from "../worker/context";
import { executeFileEviction, retireLinks, videoMount } from "./eviction";
import { retentionDigest } from "./retention-filesystem";
import { TvRetentionService, type TvRetentionAdapters } from "./tv-retention";
import { observeTvRetentionSeeds } from "./tv-retention-seeds";
import { createTvRetentionPlexReader } from "./tv-retention-plex";
import { TV_RETENTION_DEFAULT_HASH_BYTES, TV_RETENTION_DEFAULT_TIMEOUT_MS } from "./tv-retention-types";
import { tvEvictionKey } from "./tv-retention-repo";
import { tvRoots, tvViewEntries } from "../tv/publication";

const plex = createTvRetentionPlexReader();

/** Parent dispatches this job under the same global '*' resource lane as movie retention. */
export async function runTvRetentionCleanup(ctx: WorkerContext, job: JobRow, adapters: TvRetentionAdapters = {}): Promise<"done"> {
  if (!ownsMaintenance(ctx)) throw new Error("TV retention requires durable execution");
  const repository = adapters.repository ?? ctx.repo.tvRetention;
  const { evictionId } = z.object({ evictionId: z.string().uuid() }).strict().parse(JSON.parse(job.payload_json ?? "{}"));
  const eviction = repository.eviction(evictionId);
  if (!eviction || eviction.jobId !== job.id) throw new Error("TV eviction does not belong to this durable job");
  const plan = eviction.plan, root = ctx.repo.readSettings()?.tv.managedRoot;
  if (!root) throw new Error("TV storage configuration missing");
  const contentRoot = path.join(root, "objects");
  const budget = () => ({ remainingBytes: Math.max(0, Math.min(TV_RETENTION_DEFAULT_HASH_BYTES, adapters.maxHashBytes ?? TV_RETENTION_DEFAULT_HASH_BYTES)),
    deadline: performance.now() + Math.max(1, Math.min(120_000, adapters.timeoutMs ?? TV_RETENTION_DEFAULT_TIMEOUT_MS)), onBytesRead: adapters.onHashBytes });
  await executeFileEviction(ctx, eviction, {
    mount: videoMount(ctx,root,"tv"), checkpoint: "tv-retention", directory: ".podible-tv-retention",
    afterCheckpoint: adapters.afterCheckpoint, reclaimableAllocation: adapters.reclaimableAllocation, observeDisk: adapters.observeDisk,
    digest: name => retentionDigest(name, budget()),
    checkProof(file, sha256) {
      if (!plan.seedProofs.some(proof => proof.fileId === file.id && proof.sha256 === sha256))
        throw new Error("TV object changed during durable proof");
    },
    assertCurrent: () => repository.assert(plan.id),
    removalFence: effect => repository.withFence(plan.id, effect),
    supersedingRevision() {
      const intent = ctx.repo.retention.get(tvEvictionKey(plan));
      if (intent?.desiredPresence === "present" && intent.revision > plan.intentRevision) return intent.revision;
      return repository.demandChanged(plan) ? plan.intentRevision : null;
    },
    retireView: fence => retireLinks(plan,contentRoot,path.join(root,"views","plex","tv"),fence),
    async revalidate(currentFile, proofs) {
      const membership = await new TvRetentionService(ctx.repo, adapters).membership(plan.work, plan.scope);
      if (!membership.complete || !membership.fullyAired || membership.workKey !== plan.work.key || membership.episodeKeys.length !== plan.episodes.length ||
          plan.episodes.some((episode) => !membership.episodeKeys.includes(episode.key))) throw new Error("Whole TV season membership changed");
      const seeds = await observeTvRetentionSeeds({ root, objects: [currentFile].map((file) => ({ ...file, canonicalPath: path.join(contentRoot, file.relativePath),
        sizeBytes: file.sizeBytes, allocatedBytes: file.allocatedBytes, linkCount: 1, sha256: proofs.get(file.id)! })),
        downloads: plan.downloads.filter((download) => download.fileIds.includes(currentFile.id)).map((download) => ({ ...download, fileIds: [currentFile.id] })),
        memberProofs: plan.seedProofs.filter((proof) => proof.fileId === currentFile.id), budget: budget(), transmission: adapters.transmission });
      if (seeds.state !== "verified-independent-seed-store") throw new Error("TV independent seed bytes no longer verified");
      const settings = ctx.repo.readSettings()!;
      const watch = await (adapters.watchHistory ?? plex)({ tvdbId: plan.work.tvdbId ?? 0,
        episodes: plan.episodes.map((episode) => ({ ...episode, providerId: /^tvdb:([1-9]\d*)$/.exec(episode.key)?.[1] ?? "" })),
        plexUrl: settings.movies.plexUrl, plexToken: settings.movies.plexToken, plexSectionId: settings.tv.plexSectionId });
      if (watch.state !== "watched" || watch.coverage !== "global-all-users" || watch.activePlayback !== "none" || watch.episodes.length !== plan.episodes.length ||
          plan.episodes.some((episode) => !watch.episodes.some((watched) => watched.episodeId === episode.id && watched.episodeKey === episode.key &&
            watched.state === "watched" && Number.isSafeInteger(watched.playCount) && (watched.playCount ?? 0) > 0 && watched.lastViewedAt &&
            Number.isFinite(Date.parse(watched.lastViewedAt)) && Date.parse(watched.lastViewedAt) <= Date.now() + 300_000)))
        throw new Error("Whole-season global history/playback is no longer eligible");
    },
    restoredIds: result => z.object({ verifiedPresentFileIds: z.array(z.string().uuid()) }).parse(result).verifiedPresentFileIds,
    supersede: ({ present }) => repository.supersede(plan.id, present),
    finish: (absent, receipt) => repository.finish(plan.id, { ...receipt, verifiedAbsentFileIds: absent }),
    selectedEntries() {
      const settings = ctx.repo.readSettings()!;
      return tvViewEntries(ctx.repo.tv, tvRoots(root, settings.tv.plexViewPath),
        { targetId: plan.scope.targetId, includeStaged: false });
    },
  });
  return "done";
}
