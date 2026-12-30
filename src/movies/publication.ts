import { movieLink } from "@podible/movies/plex";
import type { MovieRepo } from "./repo";
import type { Movie } from "./types";
import { contentFile, reconcileView, type ViewRoots } from "../media/publication";
import type { PublishedViewEntry } from "../media/library-view";

type MovieView = Pick<MovieRepo, "targets" | "publications" | "target" | "movie" | "version">;

export interface MovieLibrary {
  scan(paths?: string[]): Promise<void>;
  verify(movie: Movie, serverVisiblePaths: string[]): Promise<boolean>;
}
export type MovieViewRoots = ViewRoots;

// Profiles may share a version, so a content path cannot identify a Plex link.
export function movieProjection(repo: MovieView, roots: MovieViewRoots, targetId: number, versionId: number) {
  const movie = repo.movie(repo.target(targetId)!.movie_id)!;
  const files = repo.version(versionId)!.files;
  const entries = files.map((file, index) => {
    const {extension,contentPath} = contentFile(roots.contentRoot,file.relativePath);
    return {
      relativePath: movieLink(movie, targetId, versionId, index, extension),
      contentPath,sizeBytes:file.sizeBytes,
    };
  });
  return { movie, entries, files };
}

/** A pure desired-state renderer: code/naming changes are applied by reconciliation. */
export function movieViewEntries(
  repo: MovieView,
  roots: MovieViewRoots,
): PublishedViewEntry[] {
  const versions = new Map<string, { targetId: number; versionId: number }>();
  for (const target of repo.targets({ forPublication: true }))
    if (target.active_version_id)
      versions.set(`${target.id}:${target.active_version_id}`, {
        targetId: target.id,
        versionId: target.active_version_id,
      });
  for (const publication of repo.publications())
    versions.set(`${publication.target_id}:${publication.version_id}`, {
      targetId: publication.target_id,
      versionId: publication.version_id,
    });
  return [...versions.values()].flatMap(({ targetId, versionId }) =>
    movieProjection(repo, roots, targetId, versionId).entries.map(entry =>
      ({...entry,versionId,itemIds:["movie:" + targetId]})));
}

export function reconcileMovieView(repo:MovieView,roots:ViewRoots,active?:()=>void) {
  return reconcileView(roots,()=>movieViewEntries(repo,roots),active);
}
