import { isVideoExtension } from "@podible/video/containers";
import path from "node:path";
import { measureView } from "../media/acquisition-latency";
import type { MovieRepo } from "./repo";
import type { Movie } from "./types";
import { publishToPlex, withPublicationLock, type PublicationRecovery } from "../media/publication";
import {
  reconcileLibraryView,
  type LibraryViewEntry,
} from "../media/library-view";

type MovieView = Pick<MovieRepo, "targets" | "publications" | "target" | "movie" | "version">;
type MoviePublication = MovieView & Pick<MovieRepo, "stagePublication" | "selectVersion" | "clearPublication" | "event">;

export interface MovieLibrary {
  scan(paths?: string[]): Promise<void>;
  verify(movie: Movie, serverVisiblePaths: string[]): Promise<boolean>;
}
export type MovieViewRoots = {
  contentRoot: string;
  viewRoot: string;
  serverViewRoot: string;
};

function safeTitle(value: string) {
  return (
    value
      .normalize("NFC")
      .replace(/[<>:"/\\|?*\x00-\x1f]/g, " ")
      .replace(/\s+/g, " ")
      .trim()
      .slice(0, 100) || "Movie"
  );
}
/** A pure desired-state renderer: code/naming changes are applied by reconciliation. */
export function movieViewEntries(
  repo: MovieView,
  roots: MovieViewRoots,
): LibraryViewEntry[] {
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
  return [...versions.values()].flatMap(({ targetId, versionId }) => {
    const target = repo.target(targetId)!;
    const movie = repo.movie(target.movie_id)!;
    const title = safeTitle(movie.title);
    const folder = `${title}${movie.year ? ` (${movie.year})` : ""} {tmdb-${movie.tmdbId}}`;
    return repo.version(versionId)!.files.map((file, index) => {
      const extension = path.extname(file.relativePath).toLowerCase();
      if (!isVideoExtension(extension))
        throw new Error("Unsupported movie container");
      const contentPath = path.resolve(roots.contentRoot, file.relativePath);
      if (
        !contentPath.startsWith(`${path.resolve(roots.contentRoot)}${path.sep}`)
      )
        throw new Error("Content file escapes root");
      return {
        relativePath: `${folder}/${title} - t${targetId}v${versionId}${index ? ` - pt${index + 1}` : ""}${extension}`,
        contentPath,
      };
    });
  });
}

export async function reconcileMovieView(
  repo: MovieView,
  roots: MovieViewRoots,
  assertActive: () => void = () => {},
) {
  return withPublicationLock(path.resolve(roots.viewRoot), async () => {
    assertActive();
    return reconcileLibraryView({
      ...roots,
      entries: movieViewEntries(repo, roots),
      assertActive,
      onLinkApplied: assertActive,
    });
  });
}

/** Intent survives a crash before indexing, after promotion, or during link retirement. */
export async function publishMovieVersion(input: {
  repo: MoviePublication;
  roots: MovieViewRoots;
  library: MovieLibrary;
  targetId: number;
  versionId: number;
  publisherId?: number;
  recovery?: PublicationRecovery;
  assertActive?: () => void;
  afterPromotion?: () => void | Promise<void>;
  scan?: boolean;
  pendingIsExpected?: boolean;
  onReconcile?: (ms: number) => void;
}) {
  const { repo, roots, library, targetId, versionId } = input;
  const active = input.assertActive ?? (() => {});
  return publishToPlex({
    media: "movie", viewRoot: roots.viewRoot, assertActive: active, recovery: input.recovery,
    stage() {
      active();
      repo.stagePublication(targetId, versionId, input.publisherId);
      return repo.publications().find(entry => entry.target_id === targetId)!.expected_revision;
    },
    reconcile: () => measureView(() => reconcileLibraryView({
      ...roots, entries: movieViewEntries(repo, roots), assertActive: active, onLinkApplied: active,
    }), input.onReconcile),
    evidence() {
      const movie = repo.movie(repo.target(targetId)!.movie_id)!;
      const content = new Set(repo.version(versionId)!.files.map(file => path.resolve(roots.contentRoot, file.relativePath)));
      const paths = movieViewEntries(repo, roots)
        .filter(entry => content.has(entry.contentPath))
        .map(entry => path.posix.join(roots.serverViewRoot, entry.relativePath));
      return { movie, paths };
    },
    scan: input.scan === false ? undefined : ({ paths }) => library.scan(paths),
    verify: ({ movie, paths }) => library.verify(movie, paths),
    pendingIsExpected: input.pendingIsExpected,
    failure: "Plex has not verified the expected movie and content paths; previous version remains active",
    async promote(revision) {
      repo.selectVersion(targetId, versionId, revision, { plexVerified: true });
      await input.afterPromotion?.();
      active();
      repo.clearPublication(targetId, versionId);
    },
    complete: () => repo.event(targetId, null, `published:${targetId}:${versionId}`, "available", "Verified in Plex and ready to watch"),
  });
}
