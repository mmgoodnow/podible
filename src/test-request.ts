import { createOrReuseBookFromOpenLibrary } from "./library/create";
import type { MovieRepo } from "./movies/repo";
import { movieCatalog } from "./movies/runtime";
import { queueMovieAcquisition } from "./movies/service";
import { configuredTvCatalog } from "./tv/catalog";
import { requestTvSelection } from "./tv/service";

type TestIntake = {
  getSettings(): Parameters<typeof movieCatalog>[0] & Parameters<typeof configuredTvCatalog>[0];
  movies: Pick<MovieRepo, "movieByTmdb" | "request">;
} & Parameters<typeof requestTvSelection>[0]
  & Parameters<typeof createOrReuseBookFromOpenLibrary>[0]
  & Parameters<typeof queueMovieAcquisition>[0];

// Operator-only entry point. Public request schemas deliberately cannot opt into retirement.
export async function requestTestItem(repo: TestIntake, userId: number, item:
  { kind: "book"; openLibraryKey: string } | { kind: "movie"; tmdbId: number } |
  { kind: "tv"; tmdbId: number; season: number }) {
  if (item.kind === "book") {
    return createOrReuseBookFromOpenLibrary(repo, item.openLibraryKey, { addedByUserId: userId, testOnly: true });
  }
  if (item.kind === "tv") {
    return requestTvSelection(repo, configuredTvCatalog(repo.getSettings()), userId,
      { tmdbId: item.tmdbId, seasonNumbers: [item.season] }, { testOnly: true });
  }
  const movie = await movieCatalog(repo.getSettings()).get(item.tmdbId);
  return repo.transaction(() => {
    if (movie.tmdbId !== item.tmdbId || repo.movies.movieByTmdb(item.tmdbId)) throw new Error("Cannot test an existing or mismatched movie");
    const request = repo.movies.request(userId, movie, repo.getSettings().movies.qualityPolicy);
    repo.testRequests.mark("movie", request.targetId, request.requestId, userId);
    queueMovieAcquisition(repo, request.targetId, "initial");
    return request;
  });
}
