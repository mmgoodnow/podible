import { tvdbAiredNumber, tvLink } from "@podible/tv/plex";
import path from "node:path";
import { contentFile, reconcileView, type ViewRoots } from "../media/publication";
import type { LibraryViewEntry, PublishedViewEntry } from "../media/library-view";
import type { TvRepo } from "./repo";
import type { TvEntry, TvEpisode } from "./types";

type TvView = Pick<TvRepo, "publicationViewRows">;
export type TvRoots = ViewRoots;
export type TvPublishedFile = { serverPath: string; episodes: TvEpisode[] };
export interface TvLibrary {
  scan(): Promise<void>;
  verify(entry: TvEntry, files: TvPublishedFile[]): Promise<boolean>;
}
export function tvRoots(root: string, serverViewRoot: string): TvRoots {
  if (!path.isAbsolute(root) || !path.isAbsolute(serverViewRoot)) throw new Error("TV roots must be absolute");
  return { contentRoot: path.join(root, "objects"), viewRoot: path.join(root, "views", "plex", "tv"), serverViewRoot };
}
export function renderTvFileEntry(entry: Pick<TvEntry, "title" | "year" | "tvdbId">, roots: TvRoots, targetId: number,
  versionId: number, filePath: string, coordinates: ReturnType<typeof tvdbAiredNumber>[], episodeIds:readonly number[]): LibraryViewEntry {
  const {extension,contentPath} = contentFile(roots.contentRoot,filePath);
  if (!episodeIds.length || coordinates.length !== episodeIds.length)
    throw Error("Combined episodes require one projection");
  return {relativePath:tvLink(entry, targetId, versionId, coordinates, extension),contentPath};
}

/** The provider's Plex projection is replaceable; it never establishes episode identity. */
export function tvViewEntries(repo: TvView, roots: TvRoots, scope?: { targetId: number; includeStaged: boolean }): PublishedViewEntry[] {
  const rows = repo.publicationViewRows(scope?.targetId, scope?.includeStaged);
  const entries: PublishedViewEntry[] = [];
  for (let i = 0; i < rows.length;) {
    const first = rows[i]!;
    const episodeIds: number[] = [];
    const activeItems: string[] = [];
    const coordinates: Array<{ season: number; episode: number }> = [];
    do {
      const row = rows[i++]!;
      if (!row.staged && !row.selected && !row.displaced)
        throw new Error("Cannot partially replace a combined episode file");
      if (row.season === null || row.episode === null)
        throw new Error("A verified TVDB aired mapping is required for this Plex view");
      coordinates.push({ season: row.season, episode: row.episode });
      episodeIds.push(row.episodeId);
      if (!row.displaced) activeItems.push("tv:" + row.targetId + ":" + row.episodeId);
    } while (rows[i]?.targetId === first.targetId && rows[i]?.versionId === first.versionId && rows[i]?.fileId === first.fileId);
    coordinates.sort((a, b) => a.season - b.season || a.episode - b.episode);
    entries.push({ ...renderTvFileEntry(first, roots, first.targetId, first.versionId, first.relativePath, coordinates,episodeIds),
      sizeBytes: first.sizeBytes, versionId:first.versionId, itemIds:activeItems });
  }
  return entries;
}
export function reconcileTvView(repo:TvView,roots:TvRoots,active?:()=>void) {
  return reconcileView(roots,()=>tvViewEntries(repo,roots),active);
}
