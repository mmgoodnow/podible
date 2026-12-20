import type { MovieRepo } from "../../src/movies/repo";

export function publishFixtureMovie(movies: MovieRepo, targetId: number, versionId: number, expectedRevision: number) {
  movies.stagePublication(targetId, versionId);
  movies.selectVersion(targetId, versionId, expectedRevision, {verified:["movie:"+targetId]});
  movies.clearPublication(targetId, versionId);
}
