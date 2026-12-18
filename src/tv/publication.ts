import { tvLink, tvdbAiredNumber } from "@podible/tv/plex";
import path from "node:path";
import { contentFile, publishToPlex, reconcileView, type PublicationGuard, type PublicationRequest, type ViewRoots } from "../media/publication";
import type { LibraryViewEntry, PublishedViewEntry } from "../media/library-view";
import type { TvRepo } from "./repo";
import type { TvEntry, TvEpisode, TvVersion } from "./types";

type TvView = Pick<TvRepo, "publicationViewRows">;
type TvPublicationStore = TvView & Pick<TvRepo,
  "entry" | "target" | "version" | "stagedVersion" | "publications" | "activeEpisodes" | "transaction" |
  "stagePublication" | "promotePublication" | "clearPublication" | "abortPublication" | "event">;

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
  const {extension,contentPath} = contentFile(roots.contentRoot,filePath);
  return {relativePath:tvLink(entry,targetId,versionId,coordinates,extension),contentPath};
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
export function reconcileTvView(repo:TvView,roots:TvRoots,active?:()=>void) {
  return reconcileView(roots,()=>tvViewEntries(repo,roots),active);
}

export function publishTvVersion(input:PublicationRequest & {
  repo:TvPublicationStore; library:TvLibrary; guard?:PublicationGuard; wanted?:()=>number[]|undefined;
}) {
  const {repo,roots,targetId,versionId,library,guard,wanted} = input;
  return publishToPlex({
    ...input,media:"tv",
    members:{
      guard,wanted,
      key:id=>"tv:"+targetId+":"+id,
      revision:()=>repo.target(targetId)!.revision,
      selected:()=>repo.activeEpisodes(targetId).filter(row=>row.version_id===versionId).map(row=>row.episode_id),
      staged:()=>repo.stagedVersion(versionId).episodeIds,
      complete:()=>repo.version(versionId)!.episodeIds,
      abort:()=>repo.abortPublication(targetId,versionId),
      rescan:()=>library.scan(),
    },
    stage:(revision,ids)=>repo.stagePublication(targetId,versionId,revision,ids),
    entries:()=>tvViewEntries(repo,roots),
    evidence() {
      const entry = repo.entry(repo.target(targetId)!.entry_id)!;
      const version = repo.stagedVersion(versionId);
      const files = versionEntries(entry,roots,targetId,version);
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
      const bindings = [...paths].map(([id,parts]) => ({
        itemId: `tv:${targetId}:${id}`, identity: JSON.stringify([versionId,entry.tvdbId,parts]),
      }));
      return {paths:files.map(file=>file.relativePath),value:{entry,files:projection},bindings};
    },
    requestScan:()=>library.scan(),
    verify:({entry,files})=>library.verify(entry,files),
    failure:"Plex has not verified the exact TV episodes and paths; existing episodes remain selected",
    promote:revision=>repo.promotePublication(targetId,versionId,revision,{plexVerified:true,verifiedSeasonPack:guard && true}),
    complete:()=>repo.event(targetId,null,`tv-published:${targetId}:${versionId}`,"available","Episode identity and file paths verified in Plex"),
  });
}
