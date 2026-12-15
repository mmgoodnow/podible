import { ownsMaintenance } from "../worker/maintenance-operation";
import { lstatSync, readFileSync, unlinkSync, readlinkSync as readFileLink, openSync, fsyncSync, closeSync } from "node:fs";
import path from "node:path";
import { z } from "zod";
import type { JobRow } from "../app-types";
import type { WorkerContext } from "../worker/context";
import { executeFileEviction } from "./eviction";
import { recoveryContained, recoveryDirectory } from "./recovery-filesystem";
import { retentionDigest } from "./retention-filesystem";
import { TvRetentionService, type TvRetentionAdapters } from "./tv-retention";
import { observeTvRetentionSeeds } from "./tv-retention-seeds";
import { createTvRetentionPlexReader } from "./tv-retention-plex";
import type { TvRetentionPlan } from "./tv-retention-types";
import { TV_RETENTION_DEFAULT_HASH_BYTES, TV_RETENTION_DEFAULT_TIMEOUT_MS } from "./tv-retention-types";
import { tvEvictionKey, type TvRetentionRepo } from "./tv-retention-repo";
import { tvRoots, tvViewEntries } from "../tv/publication";

const plex = createTvRetentionPlexReader();

function retireView(plan: TvRetentionPlan, root: string, fence: (action: () => void) => void) {
  const viewRoot = path.join(root, "views", "plex", "tv"), manifestPath = path.join(viewRoot, ".podible-view.json");
  if (!recoveryDirectory(viewRoot)) return;
  const stat = lstatSync(manifestPath);
  if (!stat.isFile() || stat.isSymbolicLink() || stat.size > 1024 ** 2) throw new Error("TV view manifest is unverified");
  const manifest = z.object({ contentId: z.string().uuid(), files: z.record(z.string(), z.array(z.string())) }).strict().parse(JSON.parse(readFileSync(manifestPath, "utf8")));
  if (manifest.contentId !== plan.contentId) throw new Error("TV view mount changed");
  try { lstatSync(path.join(viewRoot, ".podible-view-pending.json")); throw new Error("TV view publication is pending"); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
  for (const view of plan.views) {
    const destination = recoveryContained(viewRoot, view.relativePath), content = recoveryContained(path.join(root, "objects"), view.contentRelativePath);
    if (!recoveryDirectory(path.dirname(destination))) continue;
    let found;
    try { found = lstatSync(destination); } catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") continue; throw error; }
    if (!found.isSymbolicLink() || path.resolve(path.dirname(destination), readFileLink(destination)) !== content ||
        !manifest.files[view.relativePath]?.includes(view.contentRelativePath)) throw new Error("TV view path is foreign or changed");
    fence(() => {
      if (!recoveryDirectory(path.dirname(destination)) || !lstatSync(destination).isSymbolicLink() ||
          path.resolve(path.dirname(destination), readFileLink(destination)) !== content) throw new Error("TV view changed at retirement fence");
      unlinkSync(destination);
    });
    const directory = openSync(path.dirname(destination), "r");
    try { fsyncSync(directory); } finally { closeSync(directory); }
  }
  // Retain ownership entries during eviction. Missing links are replayable and can be restored
  // after newer demand; unrelated manifest entries are never rewritten or retired here.
}

/** Parent dispatches this job under the same global '*' resource lane as movie retention. */
export async function runTvRetentionCleanup(ctx: WorkerContext, job: JobRow, adapters: TvRetentionAdapters = {}): Promise<"done"> {
  if (!ownsMaintenance(ctx)) throw new Error("TV retention requires durable execution");
  const repository = adapters.repository ?? (ctx.repo as WorkerContext["repo"] & { tvRetention?: TvRetentionRepo }).tvRetention;
  if (!repository?.available()) throw new Error("TV retention repository is not integrated");
  const { evictionId } = z.object({ evictionId: z.string().uuid() }).strict().parse(JSON.parse(job.payload_json ?? "{}"));
  const eviction = repository.eviction(evictionId);
  if (!eviction || eviction.jobId !== job.id) throw new Error("TV eviction does not belong to this durable job");
  const plan = eviction.plan, root = ctx.repo.readSettings()?.tv.managedRoot;
  if (!root) throw new Error("TV storage configuration missing");
  const contentRoot = path.join(root, "objects");
  const budget = () => ({ remainingBytes: Math.max(0, Math.min(TV_RETENTION_DEFAULT_HASH_BYTES, adapters.maxHashBytes ?? TV_RETENTION_DEFAULT_HASH_BYTES)),
    deadline: performance.now() + Math.max(1, Math.min(120_000, adapters.timeoutMs ?? TV_RETENTION_DEFAULT_TIMEOUT_MS)), onBytesRead: adapters.onHashBytes });
  await executeFileEviction(ctx, eviction, {
    root, view: "tv", checkpoint: "tv-retention", directory: ".podible-tv-retention",
    afterCheckpoint: adapters.afterCheckpoint, reclaimableAllocation: adapters.reclaimableAllocation,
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
    retireView: fence => retireView(plan, root, fence),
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
    finish: (absent, before, after) => repository.finish(plan.id, {
      outcome: "evicted", verifiedAbsentFileIds: absent, diskBefore: before, diskAfter: after, attributedFreedBytes: null,
    }),
    selectedEntries() {
      const settings = ctx.repo.readSettings()!;
      return tvViewEntries(ctx.repo.tv, tvRoots(root, settings.tv.plexViewPath),
        { targetId: plan.scope.targetId, includeStaged: false });
    },
  });
  return "done";
}
