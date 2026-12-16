import type { PublicationBatch } from "@podible/engine/activation";
import type { SyncTransactionCallback } from "../db-transaction";
import { isVideoExtension } from "@podible/video/containers";
import path from "node:path";
import { measurePublicationPhase, measureView } from "../media/acquisition-latency";
import { publishToPlex, withPublicationLock, type PublicationRecovery } from "../media/publication";
import { effectPhase } from "../runtime/execution-effects";
import { reconcileLibraryView, type LibraryViewEntry, type PublishedViewEntry } from "../media/library-view";
import type { TvRepo } from "./repo";
import type { TvEntry, TvEpisode, TvVersion } from "./types";

type TvView = Pick<TvRepo, "publicationViewRows">;
type TvPublicationStore = TvView & Pick<TvRepo,
  "entry" | "target" | "version" | "stagedVersion" | "publications" | "activeEpisodes" | "transaction" |
  "stagePublication" | "promotePublication" | "clearPublication" | "abortPublication" | "event">;

export type TvRoots = { contentRoot: string; viewRoot: string; serverViewRoot: string };
export type TvPublishedFile = { serverPath: string; episodes: TvEpisode[] };
export interface TvLibrary {
  scan(): Promise<void>;
  verify(entry: TvEntry, files: TvPublishedFile[]): Promise<boolean>;
}
export function tvRoots(root: string, serverViewRoot: string): TvRoots {
  if (!path.isAbsolute(root) || !path.isAbsolute(serverViewRoot)) throw new Error("TV roots must be absolute");
  return { contentRoot: path.join(root, "objects"), viewRoot: path.join(root, "views", "plex", "tv"), serverViewRoot };
}
function safe(value: string) {
  return value.normalize("NFC").replace(/[<>:"/\\|?*\x00-\x1f]/g, " ").replace(/\s+/g, " ").trim().slice(0, 90) || "Series";
}
export function tvdbAiredNumber(episode: TvEpisode) {
  const number = episode.numbering.find((item) => item.scheme === "tvdb:aired");
  if (!number || number.season === null || number.episode === null) throw new Error("A verified TVDB aired mapping is required for this Plex view");
  return { season: number.season, episode: number.episode };
}
function versionEntries(entry: TvEntry, roots: TvRoots, targetId: number, version: TvVersion): Array<LibraryViewEntry & { episodes: TvEpisode[] }> {
  const byId = new Map(entry.episodes.map(episode => [episode.id, episode]));
  return version.files.map((file) => {
    const episodes = file.episodeIds.map((id) => byId.get(id)!);
    if (episodes.some((episode) => !episode)) throw new Error("TV file references an unknown episode");
    const coordinates = episodes.map(tvdbAiredNumber).sort((a, b) => a.season - b.season || a.episode - b.episode);
    return { ...renderTvFileEntry(entry, roots, targetId, version.id, file.relativePath, coordinates), episodes };
  });
}

export function renderTvFileEntry(entry: Pick<TvEntry, "title" | "year" | "tvdbId">, roots: TvRoots, targetId: number,
  versionId: number, filePath: string, coordinates: ReturnType<typeof tvdbAiredNumber>[]): LibraryViewEntry {
  if (!entry.tvdbId) throw new Error("Plex TV publication needs an explicit TVDB series identity");
  const title = safe(entry.title);
  const folder = `${title}${entry.year ? ` (${entry.year})` : ""} {tvdb-${entry.tvdbId}}`;
  const first = coordinates[0]!;
  if (coordinates.some((coordinate, index) => coordinate.season !== first.season || coordinate.episode !== first.episode + index))
    throw new Error("A multi-episode Plex file requires contiguous provider episodes in one season");
  const code = `S${String(first.season).padStart(2, "0")}E${String(first.episode).padStart(2, "0")}` +
    (coordinates.length > 1 ? `-E${String(coordinates.at(-1)!.episode).padStart(2, "0")}` : "");
  const extension = path.extname(filePath).toLowerCase();
  if (!isVideoExtension(extension)) throw new Error("Unsupported TV container");
  const contentPath = path.resolve(roots.contentRoot, filePath);
  if (!contentPath.startsWith(path.resolve(roots.contentRoot) + path.sep)) throw new Error("TV file escaped its canonical root");
  return { relativePath: `${folder}/Season ${String(first.season).padStart(2, "0")}/${title} - ${code} - t${targetId}v${versionId}${extension}`,
    contentPath };
}

/** The provider's Plex projection is replaceable; it never establishes episode identity. */
export function tvViewEntries(repo: TvView, roots: TvRoots, scope?: { targetId: number; includeStaged: boolean }): PublishedViewEntry[] {
  const rows = repo.publicationViewRows(scope?.targetId, scope?.includeStaged);
  const entries: PublishedViewEntry[] = [];
  for (let i = 0; i < rows.length;) {
    const first = rows[i]!;
    const itemIds: string[] = [];
    const coordinates: Array<{ season: number; episode: number }> = [];
    do {
      const row = rows[i++]!;
      if (!row.staged && !row.selected)
        throw new Error("Cannot partially replace a combined episode file");
      if (row.season === null || row.episode === null)
        throw new Error("A verified TVDB aired mapping is required for this Plex view");
      coordinates.push({ season: row.season, episode: row.episode });
      itemIds.push("tv:" + row.targetId + ":" + row.episodeId);
    } while (rows[i]?.versionId === first.versionId && rows[i]?.fileId === first.fileId);
    coordinates.sort((a, b) => a.season - b.season || a.episode - b.episode);
    entries.push({ ...renderTvFileEntry(first, roots, first.targetId, first.versionId, first.relativePath, coordinates),
      sizeBytes: first.sizeBytes, versionId:first.versionId, itemIds });
  }
  return entries;
}
export function reconcileTvView(repo: TvView, roots: TvRoots, assertActive: () => void = () => {}) {
  return withPublicationLock(roots.viewRoot, () => reconcileLibraryView({ ...roots, entries: tvViewEntries(repo, roots), assertActive }));
}
export class TvPromotionRejected extends Error {}
export class TvDemandChanged extends Error {}
export type TvPublicationGuard = {
  expectedRevision: number;
  validate(): void;
  verifyRoster(): Promise<boolean>;
  onPromote?(): void;
};

export async function publishTvVersion(input: { repo: TvPublicationStore; roots: TvRoots; library: TvLibrary; targetId: number; versionId: number; assertActive?: () => void; scan?: boolean; pendingIsExpected?: boolean; onReconcile?: (ms: number) => void; guard?: TvPublicationGuard; wanted?: () => number[] | undefined; recovery?: PublicationRecovery; batch?: PublicationBatch }) {
  const { repo, roots, targetId, versionId, library, guard } = input;
  const active = input.assertActive ?? (() => {});
  let recheckUnchangedPaths: ReadonlySet<string> | undefined;
  const reconcile = () => measureView(() =>
    reconcileLibraryView({ ...roots, entries: tvViewEntries(repo, roots), assertActive: active, recheckUnchangedPaths }), input.onReconcile);
  const readVersionPaths = () => {
    const entry = repo.entry(repo.target(targetId)!.entry_id)!;
    const version = repo.stagedVersion(versionId);
    return { entry, version, files: versionEntries(entry, roots, targetId, version) };
  };
  const pending = () => repo.publications().find(item => item.target_id === targetId);
  const selected = () => repo.activeEpisodes(targetId).some(row => row.version_id === versionId);
  const matches = (ids: number[]) => {
    const staged = new Set(repo.stagedVersion(versionId).episodeIds);
    return staged.size === ids.length && ids.every(id => staged.has(id));
  };
  let original: number[] | undefined;
  const remember = () => { original = repo.stagedVersion(versionId).episodeIds; };
  const promote = (expectedRevision: number, verifiedSeasonPack?: true) => {
    active(); repo.promotePublication(targetId, versionId, expectedRevision, { plexVerified: true, verifiedSeasonPack });
    active(); repo.clearPublication(targetId, versionId);
  };
  let fenceFailed = false;
  const guarded = <T>(action: SyncTransactionCallback<T>) => {
    try { return repo.transaction(() => { active(); return action(); }); }
    catch (error) { fenceFailed = true; throw error; }
  };
  return publishToPlex({
    media: "tv", viewRoot: roots.viewRoot, assertActive: active, reconcile, recovery: input.recovery, batch: input.batch,
    transaction: guarded,
    stage() {
      let alreadyPromoted = false;
      if (guard) guarded(() => {
        const version = repo.version(versionId);
        const activeRows = repo.activeEpisodes(targetId);
        alreadyPromoted = repo.target(targetId)?.revision === guard.expectedRevision + 1 && !!version &&
          version.episodeIds.every(id => activeRows.some(row => row.episode_id === id && row.version_id === versionId));
        if (!alreadyPromoted) {
          if (pending()?.version_id === versionId) remember();
          guard.validate();
          repo.stagePublication(targetId, versionId, guard.expectedRevision);
          if (!version || !matches(version.episodeIds))
            throw new TvPromotionRejected("Season promotion requires the entire staged pack");
          remember();
        }
      });
      else guarded(() => {
        if (input.wanted && selected() && !pending()) {
          alreadyPromoted = true;
          return;
        }
        if (pending()?.version_id === versionId) remember();
        const ids = input.wanted?.();
        if (ids && !ids.length) throw new TvDemandChanged();
        if (ids && pending()?.version_id === versionId && !matches(ids)) {
          if (selected()) throw new Error("Cannot restage a selected TV version");
          repo.abortPublication(targetId,versionId);
        }
        repo.stagePublication(targetId,versionId,undefined,ids);
        remember();
      });
      if (alreadyPromoted) return { selected:repo.activeEpisodes(targetId)
        .filter(row => row.version_id === versionId).map(row => `tv:${targetId}:${row.episode_id}`) };
      return pending()!.expected_revision;
    },
    evidence(phase) {
      const { entry, version, files } = readVersionPaths();
      const paths = new Map<number,unknown[][]>();
      const projection = files.map((file,index) => {
        const serverPath = path.posix.join(roots.serverViewRoot,file.relativePath);
        const source = version.files[index]!;
        for (const episode of file.episodes) {
          const entries = paths.get(episode.id) ?? [];
          entries.push([episode.key,episode.refs.find(ref => ref.provider === "tvdb")?.id,
            tvdbAiredNumber(episode),serverPath,source.id,source.relativePath,source.sizeBytes]);
          paths.set(episode.id,entries);
        }
        return {serverPath,episodes:file.episodes};
      });
      if (!original || paths.size !== original.length || original.some(id => !paths.has(id)))
        throw new Error("Staged episodes changed during " + phase);
      recheckUnchangedPaths = new Set(files.map(file => file.relativePath));
      const bindings = [...paths].map(([id,parts]) => ({
        itemId: `tv:${targetId}:${id}`, identity: JSON.stringify([versionId,entry.tvdbId,parts]),
      }));
      return {value:{entry,files:projection},bindings};
    },
    scan: input.scan === false ? undefined : () => library.scan(),
    verify: ({ entry, files }) => library.verify(entry, files),
    pendingIsExpected: input.pendingIsExpected,
    failure: "Plex has not verified the exact TV episodes and paths; existing episodes remain selected",
    async confirm() {
      if (guard) {
        try {
          if (!await measurePublicationPhase("tv", "verify_roster", () => guard.verifyRoster()))
            throw new TvPromotionRejected("Authoritative TV season roster changed before promotion");
        } catch (error) { fenceFailed = true; throw error; }
      }
    },
    promote(expectedRevision) {
      if (guard) {
        guard.validate();
        promote(guard.expectedRevision, true);
        guard.onPromote?.();
      } else {
        const ids = input.wanted?.();
        if (ids && !matches(ids)) throw new TvDemandChanged();
        promote(expectedRevision);
      }
    },
    async rollback() {
      if ((guard || input.wanted) && fenceFailed) {
        recheckUnchangedPaths = undefined;
        effectPhase("publication:rollback");
        repo.transaction(() => {
          active();
          if (pending()?.version_id === versionId && !selected() && original && matches(original))
            repo.abortPublication(targetId, versionId);
        });
        await reconcile();
        await library.scan();
      }
    },
    complete: () => repo.event(targetId, null, `tv-published:${targetId}:${versionId}`, "available", "Episode identity and file paths verified in Plex"),
  });
}
