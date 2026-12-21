import { expect } from "bun:test";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { seerrInstance } from "../../src/media/seerr";
import { syncSeerrRequests } from "../../src/movies/dual-write";
import { evaluateMovieShadow, syncMovieShadow } from "../../src/movies/shadow";
import { evaluateTvShadow, syncTvShadow } from "../../src/tv/shadow";
import { tvShadowInputSchema } from "../../src/tv/shadow-types";
import { syncTvRequests, tvSeerrFeedKey } from "../../src/tv/sync";
import { fixtureMovie } from "../fixtures/movie-services";
import { createFixtureSeerrSource, seerrRequest } from "../fixtures/seerr";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { fixture, fn, methods, secret, type Sweep } from "./application-worker-probe";

const unexpected = async (): Promise<never> => { throw Error("Unexpected provider request"); };

export async function requestSync(sweep: Sweep) {
  using f = fixture();
  const { repo, host, settings } = f;
  Object.assign(settings.movies.seerr, { url: "https://seerr.invalid", apiKey: secret });
  repo.settings.updateSettings(settings);
  const instance = seerrInstance(settings.movies.seerr.url);
  const polls: string[] = [];
  host.tvSyncServices = {
    source: { latest: async () => null, request: unexpected, async changes(since) {
      polls.push(since);
      return { requests: [], through: since };
    } },
    catalog: { resolveSeerr: unexpected }, enrich: unexpected,
  };
  await sweep.run(f, {
    kind: "tv_sync", id: repo.jobs.createJob({ type: "tv_sync", payload: {} }).id, operation: syncTvRequests, input: {},
    grants: {
      log: fn, artwork: undefined, native: methods("requests", "cursor", "resolve", "assertCurrent", "extend", "advance"),
      bridge: { ...methods("feed", "latestId", "start", "request", "clear", "defer", "resolveSeerr", "priorEpisodes", "enrich", "admitApproved"),
        incremental: methods("changes", "imported", "legacyIds", "pending", "retry", "attempted", "advance"),
        mapping: undefined, fallback: undefined },
    },
    inspect(d, check) {
      check(d.bridge!.feed(), null, "TV feed");
      check(d.native!.requests(), [], "native requests");
    },
  });
  expect(polls).toHaveLength(1);
  expect(repo.settings.getJsonState<object>(tvSeerrFeedKey(instance))).toEqual({ baselineId: 0, cursor: polls[0] });

  const { source, calls } = createFixtureSeerrSource([seerrRequest(41)]);
  host.seerrSource = source;
  const payload = { backfillRequestIds: [41] };
  await sweep.run(f, {
    kind: "movie_dual_write_sync", id: repo.jobs.createJob({ type: "movie_dual_write_sync", payload }).id,
    operation: syncSeerrRequests, input: payload, grants: methods("feed", "latest", "start", "imported", "movie", "admitApproved", "request"),
    inspect(d, check, hostile) {
      check(d.feed(), null, "movie feed");
      if (hostile) expect(() => d.admitApproved(seerrRequest(42), fixtureMovie)).toThrow("Not an approved movie");
    },
  });
  expect(calls.requests).toEqual([41]);
  expect(calls.movies).toEqual([fixtureMovie.tmdbId]);
  expect(repo.movieSeerr.origin(instance, 41)).toBeTruthy();
  expect(repo.movieSeerr.origin(instance, 42)).toBeFalsy();
  expect(repo.jobs.listJobsByType("movie_acquire")).toHaveLength(1);
}

export async function shadows(sweep: Sweep) {
  using f = fixture();
  const { repo, host, settings: { movies, tv } } = f;
  const localRoot = join(f.root, "observed");
  mkdirSync(localRoot);
  const name = "feature.mkv";
  const file = join(localRoot, name);
  writeFileSync(file, "fixture");
  const pathMappings = [{ remoteRoot: "/downloads", localRoot }];
  Object.assign(movies.shadow, { enabled: true, pathMappings });
  Object.assign(tv, { sonarrUrl: "https://sonarr.invalid", sonarrApiKey: secret, pathMappings });
  repo.settings.updateSettings(f.settings);
  const seen: string[] = [];
  const observation = { releaseTitle: "Fixture", sourcePaths: ["/downloads"], observedAt: new Date().toISOString() };
  const upstream = { outcome: "blocked" as const, messages: ["upstream-only"] };
  const probe = async (path: string) => {
    seen.push(path);
    return { streams: [{ codec_type: "video", codec_name: "h264", width: 1920, height: 1080 },
      { codec_type: "audio", tags: { language: "eng" } }] };
  };
  host.movieShadowServices = {
    observe: async () => [{ ...observation, key: "radarr:queue:1", movie: fixtureMovie, radarr: upstream }],
    probe, async inspect(input) {
      expect(JSON.stringify(input)).not.toContain("upstream-only");
      return { fileIndex: 0, facts: { identityVerified: true, cut: "theatrical", source: "web", proper: false }, reason: "Matched" };
    },
  };
  const sync = methods("observe", "inventory", "capture");
  const evaluate = methods("unchanged", "probe", "inspect", "finish");
  const common = { policy: movies.qualityPolicy, releaseTitle: observation.releaseTitle, files: [{ name, sizeBytes: 7 }] };
  await sweep.run(f, {
    kind: "movie_shadow_sync", id: repo.jobs.createJob({ type: "movie_shadow_sync" }).id, operation: syncMovieShadow,
    grants: sync, input: { maxCases: movies.shadow.maxCasesPerSync },
  });
  const film = repo.movieShadow.get(1)!;
  expect(film.result).toBeNull();
  await sweep.run(f, {
    kind: "movie_shadow_evaluate", id: film.jobId!, operation: evaluateMovieShadow,
    grants: evaluate, input: { ...common, movie: fixtureMovie },
  });
  expect(repo.movieShadow.get(1)!.result?.decision).toBe("import");

  const series = fixtureTvEntry();
  const episodeKey = series.episodes[1]!.key;
  host.tvShadowServices = {
    observe: async () => [{ ...observation, key: "sonarr:queue:1", episodeKeys: [episodeKey],
      entry: series, libraryPath: null, sonarr: upstream }],
    // This probe deliberately has no duration: the episode must stay unverified.
    probe, inspect: unexpected,
  };
  await sweep.run(f, {
    kind: "tv_shadow_sync", id: repo.jobs.createJob({ type: "tv_shadow_sync" }).id, operation: syncTvShadow,
    grants: sync, input: { maxCases: tv.maxCasesPerSync },
  });
  const episode = repo.tvShadow.get(1)!;
  const entry = tvShadowInputSchema.shape.entry.parse(JSON.parse(JSON.stringify(repo.tv.entryByKey(series.key))));
  expect(episode.result).toBeNull();
  await sweep.run(f, {
    kind: "tv_shadow_evaluate", id: episode.jobId!, operation: evaluateTvShadow, grants: evaluate,
    input: { ...common, entry, episodeIds: [entry.episodes.find(ep => ep.key === episodeKey)!.id] },
  });
  expect(repo.tvShadow.get(1)!.result).toMatchObject({ decision: "unobservable", probeErrors: [{ name }] });
  expect(seen).toEqual([file, file]);
  expect(repo.movies.hasTargets()).toBe(false);
  expect(repo.tv.hasTargets()).toBe(false);
}
