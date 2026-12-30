import { storeVideo, stageVideo, publishVideo, clearVideo } from "./video-state";
import { finishFixtureVideo } from "./pressure";
import type { TestStores } from "./stores";
import { randomUUID } from "node:crypto";

export function pressureSeason(repo: TestStores, user: { id: number }, number: number) {
  const settings = repo.settings.ensureSettings();
  const requested = repo.tv.request(user.id, { key: `tvdb:${number}`, title: `Season ${number}`, tvdbId: number, tmdbId: number,
    aliases: [], year: 2020, anime: false, relations: [], episodes: [{ key: `tvdb:${number}001`, title: "Episode", airDate: "2020-01-01",
      runtimeMinutes: 20, numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: null }] }] }, settings.movies.qualityPolicy, [`tvdb:${number}001`]);
  const { acquisition: a, shared } = repo.jobs.admit({ kind: "tv", requestId: requested.requestId, reason: "initial" }).primary!;
  if (shared) throw Error("Expected a newly admitted TV acquisition");
  const id = randomUUID(), version = storeVideo(repo.tv, a.key!, { identityVerified: true }, [{ id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 1, probe: {}, episodeIds: requested.episodeIds }]);
  stageVideo(repo.tv, requested.targetId, version, 0); publishVideo(repo.tv, requested.targetId, version, 0, {verified:requested.episodeIds.map(id=>"tv:"+requested.targetId+":"+id)}); clearVideo(repo.tv, requested.targetId, version);
  finishFixtureVideo(repo, "tv", a.key!);
  return { targetId: requested.targetId, scheme: "tvdb:aired", seasonNumber: 1 };
}
