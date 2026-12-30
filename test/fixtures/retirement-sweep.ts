import { expect } from "bun:test";
import type { Database } from "bun:sqlite";
import type { TorrentRetirementAdapters } from "../../src/media/torrent-retirement";
import type { TestStores } from "./stores";
import { createFixtureMovieServices } from "./movie-services";
import { tickJob, type WorkerHost } from "./native-worker";
import { dispatchSync } from "./sync-worker";
import { fixtureServices as createFixtureTvServices } from "./tv-services";

export async function retirementSweep({ db, repo }: { db: Database; repo: TestStores }, source: "books" | "screen",
  retirement: TorrentRetirementAdapters,
  jobId = repo.jobs.schedule({ type: "torrent_stewardship_collect", maxAttempts: 1 }).id,
  lifecycleReaders?: WorkerHost["lifecycleReaders"]) {
  // Nominate the same inventory page on each pass. Only the retirement daemon
  // supplies observations here; the independent telemetry provider is offline.
  repo.settings.setJsonState("torrent-stewardship:v1:cursor", { source, offset: 0 });
  expect(repo.jobs.getJobStatus(jobId)).toBe("queued");
  // Withdrawals leave view reconciliation queued. Keep those jobs (and
  // competing acquisitions) intact without contacting their providers.
  await dispatchSync(db, {
    db: repo.db, getSettings: () => repo.settings.ensureSettings(),
    lifecycleReaders, stewardshipAdapters: { connection: null, now: retirement.now, retirement },
  }, jobId);
}

export async function reconcileWithdrawal(repo: TestStores, media: "movies" | "tv", clientId: string, expectScan = true) {
  const type = media === "movies" ? "movie_reconcile" : "tv_reconcile";
  const queued = repo.jobs.listJobsByType(type).filter(job => job.status === "queued");
  expect(queued).toHaveLength(1);
  const job = queued[0]!;
  const host = { db: repo.db, getSettings: () => repo.settings.ensureSettings() };
  if (media === "movies") {
    const movie = createFixtureMovieServices(repo.settings.ensureSettings().movies.managedRoot, clientId);
    await tickJob({ ...host, movieServices: movie.services }, job.id);
    expect(movie.stats.scans).toBe(expectScan ? 1 : 0);
  } else {
    const tv = createFixtureTvServices(repo.settings.ensureSettings().tv.managedRoot, clientId);
    await tickJob({ ...host, tvServices: tv.services }, job.id);
    expect(tv.stats.scans).toBe(expectScan ? 1 : 0);
  }
  expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
}
