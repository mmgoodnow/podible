import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { assets, bookReleases, bookTorrents, catalog } from "../persistence/books";
import { rankings } from "../persistence/lifecycle";
import { registrationCache, releaseHealth } from "../persistence/transfers";

export function selectionWrites(db: Database, jobs: JobStore) {
  const books = catalog(db, jobs);
  const files = assets(db, jobs);
  const rank = rankings(db, jobs.writeFence(db));
  return {
    transaction: jobs.transaction.bind(jobs),
    admit: jobs.admit.bind(jobs),
    catalog: { getBookRow: books.getBookRow.bind(books) },
    assets: { getManifestation: files.getManifestation.bind(files) },
    rankings: { save: rank.save.bind(rank) },
  };
}

export function downloadBindings(db: Database) {
  const releases = bookReleases(db);
  const torrents = bookTorrents(db);
  const health = releaseHealth(db);
  return {
    bookReleases: { get: releases.get.bind(releases) },
    bookTorrents: { get: torrents.get.bind(torrents), members: torrents.members.bind(torrents) },
    releaseHealth: { assertEligible: health.assertEligible.bind(health) },
  };
}

export function metainfoCache(db: Database, jobs: JobStore) {
  const config = settings(db, jobs.writeFence(db));
  const cache = registrationCache(db, jobs);
  return {
    transaction: jobs.transaction.bind(jobs),
    getJsonState: config.getJsonState.bind(config),
    setJsonState: config.setJsonState.bind(config),
    registrationCache: {
      namespace: cache.namespace,
      get: cache.get.bind(cache),
      blockedUntil: cache.blockedUntil.bind(cache),
      defer: cache.defer.bind(cache),
      put: cache.put.bind(cache),
    },
  };
}
