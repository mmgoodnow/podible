import { playableVideoMember } from "@podible/video/containers";
import path from "node:path";
import { z } from "zod";
import type { TorrentRecord } from "@podible/lifecycle/registration";
import type { SettingsStore } from "../db/settings-store";
import type { TvAcquisition, TvVersion } from "./types";
import type { TorrentClient, TorrentSnapshot } from "../media/torrent-client";
import { downloadComplete, matchesTorrent } from "../media/download-lifecycle";
import { inspectDownloadMembers, videoFileIdentity } from "../media/download-members";

const relative = z.string().min(1).refine((value) => !path.isAbsolute(value) && !/[\\\x00-\x1f\x7f]/.test(value) &&
  value.split("/").every((part) => part && part !== "." && part !== ".."));
const count = z.number().int().nonnegative().safe();
export const tvSourceSchema = z.object({
  ref: z.object({ clientId: z.string().min(1), nativeId: z.string().regex(/^[a-f0-9]{40}$/) }),
  location: z.object({ rootId: z.literal("tv"), relativePath: relative }),
  offerKey: z.string().min(1), title: z.string(), provider: z.string(),
  manifest: z.object({ infoHash: z.string().regex(/^[a-f0-9]{40}$/), name: relative, size: count,
    files: z.array(z.object({ path: relative, size: count, identity: videoFileIdentity.optional() })).min(1).max(100_000) }),
}).refine((source) => source.ref.nativeId === source.manifest.infoHash &&
  source.manifest.files.reduce((sum, file) => sum + file.size, 0) === source.manifest.size &&
  new Set(source.manifest.files.map((file) => file.path.normalize("NFC").toLowerCase())).size === source.manifest.files.length);
export type TvSource = z.infer<typeof tvSourceSchema>;
const labels = z.object({ identityVerified: z.literal(true), releaseTitle: z.string(), provider: z.string() });

type Download = Pick<TorrentRecord, "client_id" | "native_id" | "offer_key" | "location_json">;
type SourceReads = Pick<SettingsStore, "getJsonState"> & {
  jobExecutionGeneration(jobId: number): number | null;
  releaseHealth: { isOfferBlocked(offer: { key: string; infoHash: string }): boolean };
  tv: {
    versionSources(targetId: number): readonly {
      version: Pick<TvVersion, "id" | "facts" | "files">;
      acquisition: Pick<TvAcquisition, "id" | "finished_at" | "job_id">;
      downloads: readonly Download[];
    }[];
  };
};

function bound(source: TvSource, downloads: readonly Download[]) {
  return downloads.some((download) => {
    if (download.client_id !== source.ref.clientId || download.native_id !== source.ref.nativeId || download.offer_key !== source.offerKey) return false;
    try { const location = JSON.parse(download.location_json); return location.rootId === "tv" && location.relativePath === source.location.relativePath; }
    catch { return false; }
  });
}

export async function reusableTvSources(repo: SourceReads, targetId: number, acquisitionId: number, missingEpisodeIds: number[]) {
  const sources = new Map<string, { source: TvSource; accounted: Map<number, Set<number>> }>();
  for (const row of repo.tv.versionSources(targetId)) {
    const { version, acquisition, downloads } = row;
    if (acquisition.id === acquisitionId || !acquisition.finished_at) continue;
    const facts = z.object({ source: tvSourceSchema }).safeParse(version.facts);
    let source = facts.success ? facts.data.source : null;
    if (!source && labels.safeParse(version.facts).success && acquisition.job_id !== null) {
      const generation = repo.jobExecutionGeneration(acquisition.job_id);
      const archived = repo.getJsonState(tvVersionProofKey(version.id, acquisition.job_id, generation));
      if (archived) source = tvSourceSchema.parse(archived);
    }
    if (source && bound(source, downloads) &&
        !repo.releaseHealth.isOfferBlocked({ key: source.offerKey, infoHash: source.ref.nativeId })) {
      const key = `${source.ref.clientId}:${source.ref.nativeId}`;
      const saved = sources.get(key) ?? { source, accounted: new Map<number, Set<number>>() };
      const plan = z.object({ plan: z.object({ files: z.array(z.object({ fileIndex: count, episodeIds: z.array(z.number().int().positive()) })) }) }).safeParse(version.facts);
      if (plan.success) for (const mapping of plan.data.plan.files) {
        if (!version.files.some((file) => file.episodeIds.length === mapping.episodeIds.length && file.episodeIds.every((id) => mapping.episodeIds.includes(id)))) continue;
        const assigned = saved.accounted.get(mapping.fileIndex) ?? new Set<number>();
        for (const id of mapping.episodeIds) assigned.add(id);
        saved.accounted.set(mapping.fileIndex, assigned);
      }
      sources.set(key, saved);
    }
  }
  const useful: { source: TvSource; skipFileIndexes: number[] }[] = [];
  let consumed = 0;
  for (const { source, accounted } of sources.values()) {
    // Never offer part of a known combined file as a standalone episode.
    const skipFileIndexes = [...accounted].filter(([, ids]) => ![...ids].every(id => missingEpisodeIds.includes(id)))
      .map(([index]) => index);
    if (source.manifest.files.every((file, index) => !playableVideoMember(file.path) || skipFileIndexes.includes(index))) consumed++;
    else useful.push({ source, skipFileIndexes });
  }
  return { sources: useful, consumed };
}

export function tvVersionProofKey(versionId: number, jobId: number, generation: number | null) {
  return `tv:version-proof:v1:${versionId}:${jobId}:${generation}`;
}

export function completeTvSource(source: TvSource, observation: TorrentSnapshot) {
  const safeHealth = observation.errorKind === "tracker" || (observation.errorKind == null && observation.message === null);
  return matchesTorrent(observation, source.ref, source.location) && downloadComplete(observation) && safeHealth &&
    observation.bytesDone === source.manifest.size && observation.sizeBytes === source.manifest.size;
}

/** Capture all metainfo members, including unadopted pack files, before trusting saved probe receipts. */
export async function tvSourceFiles(source: TvSource, client: Pick<TorrentClient,"id"|"files">, managedRoot: string) {
  if (source.ref.clientId !== client.id) throw new Error("TV source belongs to another client");
  const root = path.resolve(managedRoot, "downloads"), sourceRoot = path.resolve(root, source.location.relativePath);
  const files = await client.files(source.ref);
  const identities = await inspectDownloadMembers({ managedRoot, sourceRoot, files, manifest: source.manifest.files });
  const manifest = structuredClone(source.manifest);
  manifest.files.forEach((file, index) => { file.identity = identities[index]!; });
  return { files, sourceRoot, source: tvSourceSchema.parse({ ...source, manifest }) };
}
