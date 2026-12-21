import { expect } from "bun:test";
import { recoveryDigest } from "../../src/media/recovery-filesystem";
import { runRetentionCleanup } from "../../src/media/retention-execution";
import { processStewardshipCollection } from "../../src/media/torrent-stewardship-worker";
import { collectTransferMetrics } from "../../src/media/transfer-metrics-collect";
import { albumClients } from "../fixtures/album";
import { fixture, fn, methods, secret, type Sweep } from "./application-worker-probe";

const inspection = {
  now: undefined, observeDisk: undefined, reclaimableAllocation: undefined, seedObservation: fn, afterCheckpoint: undefined,
};
const retention = {
  movies: inspection,
  tv: { ...inspection, maxHashBytes: undefined, timeoutMs: undefined, readInventory: undefined,
    membership: undefined, onHashBytes: undefined },
  journal: methods("active", "reservations", "pressure", "unfinishedOn", "evidence", "disk", "proof", "restoreFence", "observe", "finish"),
  films: {
    ...methods("active", "testing", "reserveFilm", "cursor", "advanceCursor"),
    repo: { readSettings: fn, mountPin: fn, contentLoss: { fileIds: fn },
      movies: methods("targets", "target", "movie", "version", "publications", "activeRequestCount", "hasTargets"),
      retentionInventory: fn,
      retention: methods("get", "lastRequestAt", "retiredFileIds", "seedDownloads", "eviction", "reconcileDemand",
        "assertEviction", "withEvictionFence", "restoreMovie"),
    },
  },
  seasons: {
    ...methods("active", "testing", "pressureId", "cursor", "advanceCursor"),
    repo: { readSettings: fn, mountPin: fn, tv: methods("target", "hasTargets", "episodeClaims", "publicationViewRows"),
      retention: { get: fn },
      tvRetention: methods("inventory", "selected", "demandChanged", "eviction", "pressureCandidates", "queue",
        "assert", "withFence", "restoreSelection"),
    },
  },
  holdings: {
    ...methods("active", "libraryRoot", "bookEntries", "testingBook", "reserveHolding", "cursor", "advanceCursor", "versionFiles", "usage"),
    retention: { ...methods("get", "holding", "publishedVersions", "removalFence", "observe"),
      removals: { read: fn }, journal: methods("bookBusy", "selection", "editions", "restore") },
  },
};

export async function maintenance(sweep: Sweep) {
  using f = fixture();
  const { host, repo } = f;
  const { services } = albumClients(f.root);
  host.itemServices = services;
  const clientId = "transmission:" + crypto.randomUUID();
  const transmission = { clientId, password: secret, rpc: { async call(): Promise<never> { throw Error("Unexpected daemon request"); } } };
  host.retentionAdapters = { transmission };
  host.tvRetentionAdapters = { transmission };
  const { movies, tv, libraryRoot, retention: { minimumFreeBytes } } = f.settings;
  const id = repo.jobs.createJob({ type: "retention_cleanup" }).id;
  await sweep.run(f, {
    kind: "retention_cleanup", id, operation: runRetentionCleanup, input: { id },
    grants: {
      ...retention,
      registrations: services.registrations.map(({adapter, family, storageFamily, formats, jobs}) => ({
        adapter, family, storageFamily, formats: [...formats],
        jobs: {
          acquire: jobs.acquire, feed: jobs.feed,
          ...("rootId" in jobs && { rootId: jobs.rootId }),
          ...("import" in jobs && { import: jobs.import }),
        },
      })),
      holdings: { ...retention.holdings, publisher: {
        storage: { ...services.storage }, ownershipTag: "Podible Items",
        client: { id: "fixture", files: fn }, retirement: { read: fn }, ...methods("submitted", "publish", "verify", "retract"),
      } },
    },
    inspect(d, check, hostile) {
      const digest = recoveryDigest(f.settings);
      check(d.journal.pressure(), { minimumFreeBytes, unchanged: fn }, "cleanup guard");
      const { readSettings } = d.films.repo;
      check(Reflect.apply(readSettings, { getSettings: () => secret }, [secret]), {
        digest, retention: { minimumFreeBytes },
        movies: { managedRoot: movies.managedRoot, plexViewPath: movies.plexViewPath, digest: recoveryDigest(movies), history: fn },
      }, "movie settings");
      check(d.seasons.repo.readSettings(), { digest, resolve: fn, history: fn,
        tv: { managedRoot: tv.managedRoot, plexViewPath: tv.plexViewPath, plexSectionId: tv.plexSectionId } }, "TV settings");
      for (const source of [d.movies, d.tv]) check(source.seedObservation!(), { clientId, observe: fn }, "seed reader");
      if (!hostile) return;
      expect(() => d.films.repo.retention.assertEviction("foreign")).toThrow("Eviction does not belong");
      expect(() => d.seasons.repo.tvRetention.assert("foreign")).toThrow("Eviction does not belong");
      let calls = 0;
      d.journal.restoreFence(function(this: unknown, ...args) {
        expect(this).toBeUndefined();
        expect(args).toEqual([]);
        calls++;
      });
      expect(calls).toBe(1);
    },
  });
  expect(repo.retention.removals.forJob(id)).toEqual([]);

  const now = Date.now();
  const connection = { clientId, apiKey: secret, async get() { return { torrents: [] }; } };
  host.transferMetricsAdapters = { now: () => now, connection };
  await sweep.run(f, {
    kind: "torrent_metrics_collect", id: repo.jobs.createJob({ type: "torrent_metrics_collect" }).id, operation: collectTransferMetrics,
    grants: { now, reader: { clientId, sample: fn },
      ...methods("active", "readSettings", "learn", "page", "record", "attribution", "bookReuse", "save", "finish") },
    inspect(d, check) {
      check(d.readSettings(), { libraryRoot, movies: { managedRoot: movies.managedRoot }, tv: { managedRoot: tv.managedRoot } }, "metric roots");
    },
  });
  const at = new Date(now).toISOString();
  expect(f.db.query("SELECT resolution FROM transfer_metric_samples WHERE observed_at=? ORDER BY 1").values(at))
    .toEqual([["hourly"], ["raw"]]);

  host.stewardshipAdapters = { connection, retirement: { daemon: null } };
  await sweep.run(f, {
    kind: "torrent_stewardship_collect", id: repo.jobs.createJob({ type: "torrent_stewardship_collect" }).id,
    operation: processStewardshipCollection,
    grants: {
      retirement: { ...methods("active", "workFamily", "reviews", "busy", "available", "now", "reserve"),
        managed: undefined, sealed: methods("registered", "unfinished", "retire") },
      collection: {
        log: fn, rotation: undefined, collect: fn,
        sweep: { log: fn, page: fn, saveCursor: fn, candidates: undefined,
          tests: methods("pending", "inventory", "release", "finish", "transaction", "withdraw") },
        monitor: methods("active", "cursor", "saveCursor", "batch"),
        coverage: { ...methods("active", "tvRoot", "cursor", "saveCursor"),
          crossSeed: methods("tvLayoutCoverageCandidates", "registrationOwner", "recordTvLayoutCoverage") },
      },
    },
    inspect(d, check) {
      check(d.collection!.sweep.tests.pending(), [], "pending withdrawals");
      expect(d.retirement.sealed!.registered(services.families[0]!.family)).toBe(true);
    },
  });
  expect(repo.settings.getJsonState("torrent-stewardship:v1:cursor")).not.toBeNull();
}
