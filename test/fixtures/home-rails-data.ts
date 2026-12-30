import { storeVideo, finishVideo, requestFixtureSeasons, stageVideo, publishVideo, clearVideo } from "./video-state";
import { forMovieAdmission } from "./inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "./movie-publication";
import { randomUUID } from "node:crypto";
import type { Database } from "bun:sqlite";
import type { TestStores } from "./stores";
import { fixtureMovie, fixtureFacts } from "./movie-services";
import { fixtureTvEntry } from "./tv-catalog";

export function publishRailMovie(repo: TestStores, db: Database, userId: number, tmdbId: number, title: string, date: string) {
  const request = repo.movies.request(userId, { ...fixtureMovie, tmdbId, title, posterUrl: `https://image.tmdb.org/t/p/w342/${tmdbId}.jpg` }, repo.settings.ensureSettings().movies.qualityPolicy);
  const acquisition = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
  const fileId = randomUUID();
  const version = storeVideo(repo.movies, acquisition.id, fixtureFacts(), [{ id: fileId, relativePath: `files/${fileId.slice(0, 2)}/${fileId}.mkv`, sizeBytes: 10, probe: {} }]);
  publishFixtureMovie(repo.movies, request.targetId, version, 0); finishVideo(repo.movies, acquisition.id);
  const key = `published:${request.targetId}:${version}`;
  repo.movies.event(request.targetId, null, key, "available", "Verified in Plex and ready to watch");
  db.query("UPDATE movie_events SET created_at=? WHERE event_key=?").run(date, key);
  return { request, version, fileId };
}

export function publishRailTv(repo: TestStores, db: Database, userId: number, externalId: number, title: string, date: string, airDate: string | null) {
  const entry = fixtureTvEntry();
  entry.episodes = entry.episodes.map(ep => ({ ...ep, key: ep.key.replace("700", String(externalId)), airDate }));
  const request = requestFixtureSeasons(repo.tv, userId, { ...entry, key: `tvdb:${externalId}`, tmdbId: externalId, tvdbId: externalId, title,
    posterUrl: `https://image.tmdb.org/t/p/w342/${externalId}.jpg` }, repo.settings.ensureSettings().movies.qualityPolicy, [1]);
  const acquisition = repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial" }).primary!.acquisition;
  const fileId = randomUUID();
  const version = storeVideo(repo.tv, acquisition.key!, { identityVerified: true }, [{ id: fileId,
    relativePath: `files/${fileId.slice(0, 2)}/${fileId}.mkv`, sizeBytes: 10, probe: {}, episodeIds: [request.episodeIds[0]!] }]);
  stageVideo(repo.tv, request.targetId, version, 0); publishVideo(repo.tv, request.targetId, version, 0, {verified:["tv:"+request.targetId+":"+request.episodeIds[0]!]});
  clearVideo(repo.tv, request.targetId, version); finishVideo(repo.tv, acquisition.key!);
  const key = `tv-published:${request.targetId}:${version}`;
  repo.tv.event(request.targetId, null, key, "available", "Episode identity and file paths verified in Plex");
  db.query("UPDATE tv_events SET created_at=? WHERE event_key=?").run(date, key);
  return { request, version, fileId };
}
