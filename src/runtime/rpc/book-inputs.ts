import { stateWrites } from "./shared-inputs";
import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { settings } from "../persistence/accounts";
import { assets, bookReleases, bookTorrents, catalog } from "../persistence/books";
import { rankings } from "../persistence/lifecycle";
import { registrationCache, releaseHealth } from "../persistence/transfers";

export function selectionWrites(db: Database, jobs: LibraryStore) {
  return {
    ...methods(jobs, "transaction", "admit"),
    catalog: methods(catalog(db, jobs), "getBookRow"),
    assets: methods(assets(db, jobs), "getManifestation"),
    rankings: methods(rankings(db, jobs.writeFence(db)), "save"),
  };
}

export function downloadBindings(db: Database) {
  return {
    bookReleases: methods(bookReleases(db), "get"),
    bookTorrents: methods(bookTorrents(db), "get", "members"),
    releaseHealth: methods(releaseHealth(db), "assertEligible"),
  };
}

export function metainfoCache(db: Database, jobs: LibraryStore) {
  const config = settings(db, jobs.writeFence(db));
  const cache = registrationCache(db, jobs);
  return {
    ...stateWrites(jobs, config),
    registrationCache: {
      namespace: cache.namespace,
      ...methods(cache, "get", "blockedUntil", "defer", "put"),
    },
  };
}
