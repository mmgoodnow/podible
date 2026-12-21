import { forTvAdmission } from "./inputs";
import { admittedJob } from "./jobs";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import type { TestStores } from "./stores";
import { randomUUID } from "node:crypto";

export function pressureSeason(repo: TestStores, user: { id: number }, number: number) {
  const settings = repo.settings.ensureSettings();
  const requested = repo.tv.request(user.id, { key: `tvdb:${number}`, title: `Season ${number}`, tvdbId: number, tmdbId: number,
    aliases: [], year: 2020, anime: false, relations: [], episodes: [{ key: `tvdb:${number}001`, title: "Episode", airDate: "2020-01-01",
      runtimeMinutes: 20, numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: null }] }] }, settings.movies.qualityPolicy, [`tvdb:${number}001`]);
  const a = admittedJob(repo.jobs, queueTvAcquisition(forTvAdmission(repo), requested.requestId, "initial"), { status: "succeeded" }).acquisition;
  const id = randomUUID(), version = repo.tv.recordVersion(a.id, { identityVerified: true }, [{ id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 1, probe: {}, episodeIds: requested.episodeIds }]);
  repo.tv.stagePublication(requested.targetId, version, 0); repo.tv.promotePublication(requested.targetId, version, 0, {verified:requested.episodeIds.map(id=>"tv:"+requested.targetId+":"+id)}); repo.tv.clearPublication(requested.targetId, version); repo.tv.finishAcquisition(a.id);
  return { targetId: requested.targetId, scheme: "tvdb:aired", seasonNumber: 1 };
}
