import { movieRoots } from "../movies/acquisition-input";
import { movieViewEntries } from "../movies/publication";
import type { MovieRepo } from "../movies/repo";
import type { RetentionRepo } from "./retention-repo";
import type { LibraryStore } from "../db/library-store";
import type { z } from "zod";
import { createHash, randomUUID } from "node:crypto";
import { underPressure, rankForRemoval, pastRequestGrace } from "@podible/engine/retention";
import { promises as fs } from "node:fs";
import path from "node:path";
import { createPlexWatchHistoryReader, readPlexWatchHistory } from "./plex-watch-history";
import { RetentionService, type RetentionServiceAdapters, type RetentionResourceDetail } from "./retention-service";
import { ext4ReclaimableAllocation, freezeRemoval, observeRetentionDisk } from "./retention-filesystem";
import { retentionEvictionPlanSchema, type retentionPreviewSchema, type RetentionEvictionPlan } from "./retention-policy-types";

export type RetentionAdapters = RetentionServiceAdapters & {
  observeDisk?: typeof observeRetentionDisk;
  now?: () => number;
  afterCheckpoint?: (name: string) => void | Promise<void>;
};
export type RetentionPreview = z.infer<typeof retentionPreviewSchema>;
export type RetentionCandidate = RetentionPreview["candidates"][number];
export const freshWatch = createPlexWatchHistoryReader({ cacheTtlMs: 0 });

type MovieInspection = ConstructorParameters<typeof RetentionService>[0] & {
  movies: Pick<MovieRepo, "activeRequestCount" | "publicationViewRows">;
  retention: Pick<RetentionRepo, "lastRequestAt">;
};

export function retentionConfiguration(repo: Pick<MovieInspection, "readSettings">) {
  const settings = repo.readSettings();
  if (!settings) throw new Error("Retention requires existing server configuration");
  const movies = settings.movies;
  if (!movies || typeof movies.managedRoot !== "string" || !path.isAbsolute(movies.managedRoot) ||
      typeof movies.plexViewPath !== "string" || !path.isAbsolute(movies.plexViewPath)) throw new Error("Owned movie storage is not configured");
  return { movies, hash: "digest" in settings ? settings.digest : createHash("sha256").update(JSON.stringify(settings)).digest("hex"), policy: settings.retention };
}

export function retentionAdapters(adapters: RetentionAdapters): RetentionServiceAdapters {
  return { watchHistory: readPlexWatchHistory, reclaimableAllocation: ext4ReclaimableAllocation, ...adapters };
}

export async function inspectRetentionCandidate(repo: MovieInspection, targetId: number, adapters: RetentionAdapters = {}, fresh = false) {
  const target = repo.movies.target(targetId);
  if (!target) throw new Error("Unknown movie target");
  const key = { namespace: "movie-target", id: String(targetId) }, intent = repo.retention.get(key);
  const blockers: string[] = [];
  if (!intent) blockers.push("untracked-resource");
  const requested = repo.retention.lastRequestAt(targetId);
  if (!pastRequestGrace([requested], adapters.now?.() ?? Date.now())) blockers.push("fresh-or-unknown-request");
  if (target.active_version_id === null) blockers.push("no-selected-version");
  const title = repo.movies.movie(target.movie_id)?.title ?? `Movie target ${targetId}`;
  const base: RetentionCandidate = { targetId, title, eligible: false, blockers, expectedRevision: intent?.revision ?? null,
    expectedTargetRevision: target.revision, reclaimableBytes: null, playCount: null, lastViewedAt: null };
  if (blockers.length) return { candidate: base, detail: null as RetentionResourceDetail | null };
  const detail = await new RetentionService(repo, retentionAdapters(adapters)).audit(key, { wholeResource: true, fresh, now: adapters.now?.() });
  blockers.push(...detail.audit.blockers.map((blocker) => blocker.code));
  return { candidate: { ...base, blockers: [...new Set(blockers)], eligible: blockers.length === 0,
    reclaimableBytes: detail.verifiedReclaimableBytes, playCount: detail.watch.playCount, lastViewedAt: detail.watch.lastViewedAt }, detail };
}

export function movieRemoval(repo: { movies: Pick<MovieRepo, "activeRequestCount"> }, device: string, row: RetentionCandidate) {
  return { media: "movie" as const, key: "movie:" + row.targetId, device, targetId: row.targetId,
    eligible: row.eligible, requests: repo.movies.activeRequestCount(row.targetId),
    reclaimableBytes: row.reclaimableBytes, history: [row] as const };
}

export async function previewRetention(repo: MovieInspection, adapters: RetentionAdapters = {},
  input: { targetId?: number; afterTargetId?: number; limit?: number } = {}): Promise<RetentionPreview> {
  const configuration = retentionConfiguration(repo);
  const disk = await (adapters.observeDisk ?? observeRetentionDisk)(path.join(configuration.movies.managedRoot,"objects"));
  const pressure = underPressure(disk.state === "known" ? disk.availableBytes : null, configuration.policy.minimumFreeBytes);
  if (input.targetId === undefined && pressure !== true) return { mode: "pressure-preview", disk, pressure, candidates: [], nextAfterTargetId: null };
  return { mode: "pressure-preview", disk, pressure, ...await movieRetentionPage(repo, adapters, disk.device ?? "", input) };
}

export async function movieRetentionPage(repo: MovieInspection, adapters: RetentionAdapters, device: string,
  input: { targetId?: number; afterTargetId?: number; limit?: number }) {
  const targets = movieRetentionTargets(repo,input);
  const candidates: RetentionCandidate[] = [];
  for (const target of targets) candidates.push((await inspectRetentionCandidate(repo, target.id, adapters)).candidate);
  const ordered = rankForRemoval(candidates.map(row => movieRemoval(repo, device, row)));
  return { candidates: ordered.map(entry => entry.option.history[0]),
    nextAfterTargetId: targets.at(-1)?.id ?? null };
}

type MovieEvictionInput = { targetId: number; expectedRevision: number; reason: string } &
  ({ mode: "operator" } | { mode: "pressure"; ranked: RetentionCandidate });

export async function prepareMovieEviction(repo: MovieInspection, input: MovieEvictionInput,
  adapters: RetentionAdapters = {}): Promise<RetentionEvictionPlan> {
  const configuration = retentionConfiguration(repo);
  const { candidate, detail } = await inspectRetentionCandidate(repo, input.targetId,
    { ...adapters, watchHistory: adapters.watchHistory ?? freshWatch }, true);
  if (!candidate.eligible || !detail) throw new Error(`Movie eviction blocked: ${candidate.blockers.join(", ")}`);
  if (candidate.expectedRevision !== input.expectedRevision) throw new Error("Retention revision changed; refresh the preview");
  // Fresh history can still be eligible but no longer win against other families.
  if (input.mode === "pressure" && (input.ranked.expectedTargetRevision !== candidate.expectedTargetRevision ||
      input.ranked.playCount !== candidate.playCount || input.ranked.lastViewedAt !== candidate.lastViewedAt ||
      input.ranked.reclaimableBytes !== candidate.reclaimableBytes)) throw Error("Movie pressure evidence changed");
  const root = path.join(configuration.movies.managedRoot, "objects");
  const marker = JSON.parse(await fs.readFile(path.join(root, ".podible-content.json"), "utf8"));
  const disk = await (adapters.observeDisk ?? observeRetentionDisk)(root);
  if (disk.state !== "known" || !disk.device) throw new Error("Movie filesystem is unknown");
  const files = await freezeRemoval(root,detail.files,disk.device);
  if (retentionConfiguration(repo).hash !== configuration.hash) throw new Error("Retention configuration changed during preview");
  const target = repo.movies.target(input.targetId)!;
  if (target.revision !== candidate.expectedTargetRevision) throw new Error("Movie selection changed during preview");
  const roots=movieRoots(configuration.movies.managedRoot,configuration.movies.plexViewPath);
  const views=movieViewEntries(repo.movies,roots,{targetId:target.id,includeStaged:false}).map(entry=>{
    const contentRelativePath=path.relative(root,entry.contentPath);
    if (entry.versionId!==target.active_version_id || !files.some(file=>file.relativePath===contentRelativePath))
      throw Error("Movie playback changed during preview");
    return {relativePath:entry.relativePath,contentRelativePath};
  });
  return retentionEvictionPlanSchema.parse({ id: randomUUID(), targetId: input.targetId, mode: input.mode, reason: input.reason,
    expectedRevision: input.expectedRevision, expectedTargetRevision: target.revision, activeVersionId: target.active_version_id,
    intentRevision: input.expectedRevision + 1, targetRevision: target.revision + 1, settingsHash: configuration.hash,
    contentId: marker.id, device: disk.device, files, views, createdAt: new Date(adapters.now?.() ?? Date.now()).toISOString() });
}

export async function queueMovieEviction(repo: MovieInspection & Pick<LibraryStore, "schedule"> & { retention: Pick<RetentionRepo, "queueEviction"> }, input: { targetId: number; expectedRevision: number; reason: string },
  adapters: RetentionAdapters = {}) {
  const plan = await prepareMovieEviction(repo, { ...input, mode: "operator" }, adapters);
  const eviction = repo.retention.queueEviction(plan, (evictionId) => repo.schedule({
    type: "retention_cleanup", payload: { evictionId }, idempotencyKey: `retention-eviction:${evictionId}`, maxAttempts: 5,
  }).id);
  return { evictionId: eviction.id, jobId: eviction.jobId };
}

export function movieRetentionTargets(repo: { movies: Pick<MovieRepo, "targets"> }, input: { targetId?: number; afterTargetId?: number; limit?: number }) {
  const limit = Math.max(1, Math.min(100, input.limit ?? 20));
  const all = repo.movies.targets().filter((target) => target.active_version_id !== null).sort((a, b) => a.id - b.id);
  const after = all.filter((target) => target.id > (input.afterTargetId ?? 0));
  return input.targetId === undefined ? (after.length ? after : all).slice(0, limit) : all.filter((target) => target.id === input.targetId);
}
