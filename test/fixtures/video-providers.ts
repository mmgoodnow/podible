import type { Database } from "bun:sqlite";
import { IndexerSearchError, indexerCooldown } from "@podible/application/providers";
import { setSystemTime, spyOn } from "bun:test";
import type { MovieServices } from "../../src/movies/operations";
import type { TvServices } from "../../src/tv/runtime";
import type { TvEntry } from "../../src/tv/types";
import * as lifecycle from "../../src/worker/lifecycle/providers";
import { fixtureMovie } from "./movie-services";

type VideoFixtures = { movie?: MovieServices; tv?: TvServices; entry?: () => TvEntry };

// Only the external I/O is replaced. Keep storage validation, reading,
// selection, publication and recovery on the worker's normal path.
export function videoPorts(settings: Parameters<typeof lifecycle.providers>[0], format: string,
  input: VideoFixtures): lifecycle.Providers {
  const services = format === "movie" ? input.movie : format === "tv" ? input.tv : undefined;
  if (!services) throw Error("No video fixture for " + format);
  return {
    ...lifecycle.downloadLocation(settings, format),
    client: services.client,
    metainfo: offer => services.fetchMetainfo(offer),
    async search(query) {
      if (format === "tv" && !input.entry) throw Error("Missing fixture series");
      const { offers, deferred } = format === "movie"
        ? await input.movie!.search(fixtureMovie, query)
        : await input.tv!.search(input.entry!(), query);
      if (!offers.length && deferred?.length) {
        throw new IndexerSearchError(deferred.map(row => indexerCooldown(row.provider, Date.parse(row.retryAt))));
      }
      return {offers,deferred};
    },
  };
}

export function videoProviders(input: VideoFixtures, fallback = lifecycle.providers) {
  if ("mock" in lifecycle.providers) throw Error("Bind mixed providers in a single fixture scope");
  return spyOn(lifecycle, "providers").mockImplementation((settings, format, directory) =>
    (format === "movie" && input.movie) || (format === "tv" && input.tv)
      ? videoPorts(settings, format, input) : fallback(settings, format, directory));
}

// Let the real scheduler consume its next deadline. Waking a retired
// transfer job would leave a parked acquisition asleep.
export function videoClock(db: Database) {
  return {
    advance(connection = db) {
      const next = connection.query<{due: number | null}, []>(`
        SELECT min(due_ms) AS due FROM operations
        WHERE kind='acquisition' AND status IN ('ready','waiting')`).get()?.due;
      if (next != null && next >= Date.now()) setSystemTime(next + 1);
    },
    [Symbol.dispose]() { setSystemTime(); },
  };
}
