import { expect } from "bun:test";
import { seerrInstance } from "../../src/media/seerr";
import { syncSeerrRequests } from "../../src/movies/dual-write";
import { syncTvRequests, tvSeerrFeedKey } from "../../src/tv/sync";
import { fixtureMovie } from "../fixtures/movie-services";
import { createFixtureSeerrSource, seerrRequest } from "../fixtures/seerr";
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
    kind: "tv_sync", id: repo.jobs.schedule({ type: "tv_sync", payload: {} }).id, operation: syncTvRequests, input: {},
    grants: {
      log: fn, artwork: undefined, native: methods("requests", "cursor", "resolve", "assertCurrent", "extend", "advance"),
      bridge: { ...methods("feed", "latestId", "start", "clear", "defer", "resolveSeerr", "priorEpisodes", "enrich", "admitApproved"),
        request: undefined, incremental: methods("changes", "imported", "pending", "retry", "attempted", "advance"),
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
    kind: "movie_dual_write_sync", id: repo.jobs.schedule({ type: "movie_dual_write_sync", payload }).id,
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
  expect(f.db.query("SELECT id FROM operations WHERE kind='acquisition' AND id LIKE 'acquisition:movie:%'").values()).toHaveLength(1);
}
