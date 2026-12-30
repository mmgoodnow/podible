import { promises as fs } from "node:fs";
import path from "node:path";
import type { displacement } from "@podible/lifecycle/retirement";
import type { StorageRoots } from "../media/managed-roots";
import type { LibraryStore } from "../db/library-store";
import type { TvRepo } from "./repo";
import type { RetentionRepo } from "../media/retention-repo";
import type { CrossSeedRepo } from "../media/cross-seed-state";
import type { TorrentRecordsRepo } from "../db/torrent-records";
import type { MountRead } from "../media/recovery-filesystem";
import type { AppSettings } from "@podible/application/settings-schema";
import { finalizedCanonicalObject, readCanonicalDownload, resolveDownloadMembers } from "../media/canonical-download";
import { idleTorrentUseRevision } from "../media/torrent-retirement-admission";
import { retirementDigest } from "../media/torrent-retirement-evidence";
import { completeDaemonRecord, type RetirementDaemon, type RetirementDaemonSnapshot } from "../media/torrent-retirement-transmission";
import type { RetirementBinding } from "../media/torrent-retirement-types";
import { boundedStewardshipFetch, stewardshipBinding, verifyStewardshipDirectory } from "../media/torrent-stewardship";
import { assertVideoStorage } from "../media/video-storage";
import { currentEffects } from "../runtime/execution-effects";
import { tvRetirementSource, type SourceProof } from "./retirement-source";
import { PlexTvLibrary } from "./plex";
import { tvdbAiredNumber } from "@podible/tv/plex";
import { tvViewEntries, tvRoots, type TvLibrary } from "./publication";
import { tvSourceSchema, type TvSource } from "./source-reuse";
import type { TvVersion } from "./types";

type Source = { binding: RetirementBinding; source: TvSource; version: TvVersion; proof: SourceProof };
export type PackRetirementLibrary = Pick<TvLibrary, "verify">;
const same = (a: unknown, b: unknown) => retirementDigest(a) === retirementDigest(b);
const ids = (values: readonly number[]) => [...values].sort((a, b) => a - b);

type Plex = { url: string; token: string; sectionId: string };
export function packPlayback(plex: Plex) {
  return {
    digest: (before: unknown[], after: unknown[]) => retirementDigest([...before, plex, ...after]),
    verify(entry: Parameters<TvLibrary["verify"]>[0], files: Parameters<TvLibrary["verify"]>[1]) {
      const deadline = AbortSignal.any([AbortSignal.timeout(8_000), ...(currentEffects() ? [currentEffects()!.signal] : [])]);
      const library = new PlexTvLibrary(plex, Object.assign((input: Parameters<typeof fetch>[0], init?: RequestInit) =>
        boundedStewardshipFetch(input, { ...init, signal: AbortSignal.any([deadline, ...(init?.signal ? [init.signal] : [])]) }),
        { preconnect: fetch.preconnect }));
      return library.verify(entry, files);
    },
  };
}
export type PackStorage = StorageRoots & { tv: { plexViewPath: string }; playback: ReturnType<typeof packPlayback> };
type PackInventory = Parameters<typeof idleTorrentUseRevision>[0] & Pick<LibraryStore, "getJobStatus"> & {
  tv: Pick<TvRepo, "target" | "publicationAcquisitionId" | "requestById" |
    "wantedEpisodeIds" | "entry" | "activeEpisodes" | "version" | "acquisition" | "downloadBindings" | "versionDownloads" | "publicationViewRows">;
  retention: Pick<RetentionRepo, "get">;
  crossSeed: Pick<CrossSeedRepo, "registrationOwner">;
  readSettings(): PackStorage | AppSettings | null;
  reuseTorrent(ref: { clientId: string; nativeId: string }): ReturnType<TorrentRecordsRepo["get"]>;
};

// Older canonical imports carry a sealed source manifest. The destination
// adapter proves the exact selected paths and their sources, independently
// of how the engine chose a replacement.
export function inspectCanonicalTv(repo: PackInventory, pair: NonNullable<ReturnType<typeof displacement>>, binding: RetirementBinding) {
  const tv = repo.tv, settings = repo.readSettings();
  function source(origin: typeof pair.previous): Source {
    const version = tv.version(Number(origin.versionId.split(":")[1]));
    const acquisition = version && tv.acquisition(version.acquisitionId);
    const row = repo.reuseTorrent({ clientId: origin.clientId, nativeId: origin.infoHash });
    const proof = row && version && tvRetirementSource(version,row);
    const current = row && stewardshipBinding(repo, "screen", { ...row }, origin.clientId);
    if (!proof || !version || !acquisition || !acquisition.finished_at || !current || current.media !== "tv" ||
        "tv:" + version.id !== origin.versionId || "tv:" + acquisition.id !== origin.acquisitionId ||
        acquisition.target_id !== version.targetId || row?.transfer_id !== origin.transferId ||
        !tv.downloadBindings([acquisition.id]).some(item => item.torrentId === proof.torrentId) ||
        !tv.versionDownloads(version.id).some(item => item.id === proof.torrentId) ||
        repo.crossSeed.registrationOwner({ clientId: proof.clientId, nativeId: proof.infoHash }))
      throw new Error("Exact finished TV acquisition source is no longer owned");
    const saved = tvSourceSchema.parse((version.facts as { source: unknown }).source);
    if (saved.manifest.files.length > 256) throw new Error("TV source inventory exceeded the retirement budget");
    return { binding: current, source: saved, version, proof };
  }
  const replacement = source(pair.current), displaced = source(pair.previous);
  const {targetId,id:packVersionId,episodeIds} = replacement.version;
  const target = tv.target(targetId), acquisition = tv.acquisition(replacement.version.acquisitionId)!;
  const requestId = acquisition.request_id, entry = target && tv.entry(target.entry_id);
  if (!settings || !target || !entry?.tvdbId || !requestId || entry.episodes.length > 5000 ||
      tv.publicationAcquisitionId(targetId) !== undefined || displaced.version.targetId !== targetId ||
      displaced.version.entryId !== entry.id || replacement.version.entryId !== entry.id ||
      displaced.binding.bindingDigest !== binding.bindingDigest)
    throw new Error("Current TV publication is unavailable");
  const roster = entry.episodes.filter(episode=>episodeIds.includes(episode.id));
  const selected = tv.activeEpisodes(targetId).filter(row=>row.version_id===packVersionId);
  const request = tv.requestById(requestId), requested = new Set(tv.wantedEpisodeIds(requestId));
  const targetIntent = repo.retention.get({ namespace: "tv-target", id: String(targetId) });
  const seasonIntents = roster.map(ep=>repo.retention.get({ namespace: "tv-season", id: targetId + ":tvdb:aired:" + tvdbAiredNumber(ep).season }));
  if (request?.target_id !== targetId || request.withdrawn_at || episodeIds.some(id=>!requested.has(id)) ||
      targetIntent?.desiredPresence==="evicted" || seasonIntents.some(intent=>intent?.desiredPresence==="evicted") ||
      !same(ids(selected.map(row=>row.episode_id)),ids(episodeIds)) || !same(ids(roster.map(row=>row.id)),ids(episodeIds)) ||
      roster.some(episode => episode.identity.stability !== "provider" || !/^tvdb:[1-9]\d*$/.test(episode.key) ||
        episode.numbering.filter(n=>n.scheme==="tvdb:aired").length!==1 || !tvdbAiredNumber(episode).episode))
    throw new Error("Exact current TV selection is unavailable");
  const job = acquisition.job_id === null ? null : repo.getJobStatus(acquisition.job_id);
  const anchorUse = idleTorrentUseRevision(repo,{clientId:pair.current.clientId,infoHash:pair.current.infoHash});
  if ((acquisition.job_id !== null && (!job || ["queued", "running"].includes(job))) || anchorUse===null)
    throw new Error("Replacement is still in use");
  const roots = tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath);
  const plex = "playback" in settings ? settings.playback : packPlayback({
    url: settings.movies.plexUrl, token: settings.movies.plexToken, sectionId: settings.tv.plexSectionId,
  });
  const views = tvViewEntries(tv,roots,{targetId,includeStaged:false}).filter(v=>v.versionId===packVersionId);
  const files = replacement.version.files.map(file => {
    const episodes = file.episodeIds.map(id => roster.find(episode => episode.id === id)!);
    const [view,extra] = views.filter(v=>v.contentPath===path.join(roots.contentRoot,file.relativePath));
    if (!view || extra || !same(ids(view.itemIds.map(item=>Number(item.split(":")[2]))),ids(file.episodeIds)))
      throw Error("Missing verified pack link");
    return { ...view, serverPath: path.posix.join(roots.serverViewRoot, view.relativePath), episodes };
  });
  return { replacement, displaced, roots, plex, files, entry,

    digest: plex.digest([pair, displaced.proof, replacement.proof, target.revision, request, targetIntent, seasonIntents], [roots, anchorUse,
      replacement.binding.bindingDigest, replacement.version.files, displaced.version.files, files]) };
}

function exactDaemonSource(source: Source, observed: RetirementDaemonSnapshot) {
  const row = completeDaemonRecord(source.binding, observed), expected = source.source.manifest;
  // Sealing disables all wanted files to prevent repairs from rewriting adopted TV objects.
  if (!row.labels.includes("Podible Seed Only") || row.totalSize !== expected.size ||
      row.files?.length !== expected.files.length || row.fileStats?.length !== expected.files.length ||
      expected.files.some((file, index) => {
        const current = row.files?.[index];
        return !current || current.name !== file.path || current.length !== file.size || current.bytesCompleted !== file.size ||
          row.fileStats?.[index]?.wanted !== false;
      })) throw new Error("Daemon source does not match every nominated member");
  return row;
}

type Pack = ReturnType<typeof inspectCanonicalTv>;
export function verifyPackCandidate(pack: Pack, snapshot: RetirementDaemonSnapshot) {
  return exactDaemonSource(pack.displaced, snapshot);
}

async function verifyLayout(repo: Pick<PackInventory, "readSettings">, source: Source, contentRoot: string) {
  const { binding, proof, version } = source, expected = source.source.manifest.files;
  await verifyStewardshipDirectory(repo, binding);
  const plan = await readCanonicalDownload(contentRoot, binding.directory);
  if (!plan?.ready || !plan.sealed || plan.clientId !== binding.clientId || plan.infoHash !== binding.hash ||
      plan.files.length !== expected.length || plan.files.some((file, index) => file.path !== expected[index]!.path || file.size !== expected[index]!.size))
    throw new Error("Sealed canonical source layout is unavailable");
  const resolve = resolveDownloadMembers(contentRoot, binding.directory, plan);
  const members = new Map(proof.members.map(member => [member.fileIndex, member.contentFileId]));
  for (const [index, file] of expected.entries()) {
    const resolved = await resolve(path.join(binding.directory, file.path), file.size);
    const stat = await fs.lstat(resolved.path);
    const current = { mtimeMs: stat.mtimeMs, ctimeMs: stat.ctimeMs, device: stat.dev, inode: stat.ino };
    if (!stat.isFile() || stat.size !== file.size || BigInt(stat.dev) !== resolved.stat.dev || BigInt(stat.ino) !== resolved.stat.ino ||
        !same(current, file.identity)) throw new Error("Verified source member identity changed");
    const id = members.get(index);
    if (id) {
      const content = version.files.find(item => item.id === id)!;
      const finalized = await finalizedCanonicalObject(contentRoot, resolved.path);
      if (finalized?.id !== id || finalized.relativePath !== content.relativePath || finalized.sizeBytes !== content.sizeBytes)
        throw new Error("Selected or displaced canonical object identity changed");
    }
  }
  if (!same(plan, await readCanonicalDownload(contentRoot, binding.directory))) throw new Error("Canonical source layout changed");
}

/** Only read-only layout, daemon and Plex verification. Never stages publication, scans Plex, or modifies a file. */
export async function verifyTvPackRetirement(repo: Pick<PackInventory, "readSettings"> & MountRead, pack: Pack, candidate: RetirementDaemonSnapshot,
  daemon: RetirementDaemon, active: () => void, library?: PackRetirementLibrary) {
  const plex = library ?? pack.plex;
  active();
  if (!await plex.verify(pack.entry, pack.files)) throw new Error("Plex no longer verifies every exact selected episode and path");
  active();
  await assertVideoStorage(repo, pack.roots.contentRoot);
  await verifyLayout(repo, pack.displaced, pack.roots.contentRoot);
  await verifyLayout(repo, pack.replacement, pack.roots.contentRoot);
  for (const file of pack.files) {
    const view = path.join(pack.roots.viewRoot, file.relativePath);
    if (await fs.realpath(path.dirname(view)) !== path.dirname(view) || !(await fs.lstat(view)).isSymbolicLink() ||
        await fs.realpath(view) !== file.contentPath) throw new Error("Exact selected TV view is unavailable");
  }
  return verifyPackAnchor(pack, candidate, daemon, active);
}

export async function verifyPackAnchor(pack: Pack, candidate: RetirementDaemonSnapshot, daemon: RetirementDaemon, active: () => void) {
  active();
  const anchor = await daemon.read(pack.replacement.binding, true);
  active();
  const row = exactDaemonSource(pack.replacement, anchor);
  if (anchor.identityDigest !== candidate.identityDigest || anchor.sessionDigest !== candidate.sessionDigest || row.id === candidate.record?.id)
    throw new Error("Pack and displaced registrations are not distinct records in one private daemon session");
  return retirementDigest([anchor.identityDigest, anchor.sessionDigest, row.id, pack.replacement.proof]);
}
