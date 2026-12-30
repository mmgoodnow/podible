import { stageVideo, publishVideo, clearVideo } from "./video-state";
import type { MovieRepo } from "../../src/movies/repo";

export function publishFixtureMovie(movies: MovieRepo, targetId: number, versionId: number, expectedRevision: number) {
  stageVideo(movies, targetId, versionId);
  publishVideo(movies, targetId, versionId, expectedRevision, {verified:["movie:"+targetId]});
  clearVideo(movies, targetId, versionId);
}
