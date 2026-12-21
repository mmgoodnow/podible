import { movies } from "../media/movie-registration";
import type { MovieRepo } from "./repo";
import type { Movie } from "./types";
import { contentFile, plexEvidence, publishToPlex, reconcileView, type PublicationRequest, type ViewRoots } from "../media/publication";
import type { PublishedViewEntry } from "../media/library-view";

type MovieView = Pick<MovieRepo, "targets" | "publications" | "target" | "movie" | "version">;
type MoviePublication = MovieView & Pick<MovieRepo, "stagePublication" | "selectVersion" | "clearPublication" | "event" | "transaction">;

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
      relativePath:movies.policy.publication("movie:"+targetId,String(versionId),{movie,index,extension}),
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

export function publishMovieVersion(input:PublicationRequest & {
  library:MovieLibrary; publisherId?:number;
} & ({repo:MoviePublication} | {repo:Omit<MoviePublication,"selectVersion">; recovery:NonNullable<PublicationRequest["recovery"]>})) {
  const {repo,roots,library,targetId,versionId} = input;
  return publishToPlex({
    ...input,media:"movie",
    stage:()=>repo.stagePublication(targetId,versionId,input.publisherId),
    entries:()=>movieViewEntries(repo,roots),
    evidence() {
      const {movie,entries,files} = movieProjection(repo, roots, targetId, versionId);
      const {projection,...proof} = plexEvidence(input,files,entries,(_,serverPath) => ({
        value:serverPath,items:[{itemId:"movie:"+targetId,identity:String(movie.tmdbId)}],
      }));
      return {...proof,value:{movie,paths:projection}};
    },
    requestScan:({paths})=>library.scan(paths),
    verify:({movie,paths})=>library.verify(movie,paths),
    failure: "Plex has not verified the expected movie and content paths; previous version remains active",
    promote(revision,verified) {
      if (!("selectVersion" in repo)) throw Error("Recovery cannot select a movie version");
      repo.selectVersion(targetId,versionId,revision,{plexVerified:true,verified});
    },
    complete:()=>repo.event(targetId,null,`published:${targetId}:${versionId}`,"available","Verified in Plex and ready to watch"),
  });
}
