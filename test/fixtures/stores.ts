import type { Database } from "bun:sqlite";
import { builtinIdentities, orderedIdentity } from "@podible/application/formats";
import { album, tracks } from "./album-family";
import type { JobStore } from "../../src/db/job-store";
import { identity, notifications, settings } from "../../src/runtime/persistence/accounts";
import { assets, bookReleases, bookTorrents, catalog, chapters, downloads, testRequests } from "../../src/runtime/persistence/books";
import { itemJobs, operations, startJobs } from "../../src/runtime/persistence/jobs";
import {
  contentLoss, intake, rankings, recoveryCommands, registrations, retention, selections, tvRetention,
} from "../../src/runtime/persistence/lifecycle";
import {
  acquisitionLatency, activityReads, getHealthSummary, readHomeRecent, readMigrationCoverage,
  readRecoveryInventory, readStewardshipInventory, readStewardshipTitles, readTorrentRetirementConsumers,
  retentionInventory, setStewardshipBindingProof,
} from "../../src/runtime/persistence/queries";
import {
  crossSeed, registrationCache, releaseHealth, releaseInbox, reuse, trackerAnnounces, transferMetrics, transfers,
} from "../../src/runtime/persistence/transfers";
import { movieSeerr, movieShadow, movies, screenIssues, tv, tvShadow } from "../../src/runtime/persistence/video";

// Arrange and inspect SQLite fixtures. Application startup takes db, not these handles.
export function testStores(db: Database, beforeWrite?: () => void) {
  return storesForJobs(db, startJobs(db, beforeWrite, itemIdentities));
}

export type TestStores = ReturnType<typeof testStores>;

// Direct store fixtures supply identities, not server or worker providers.
const itemIdentities = [...builtinIdentities, orderedIdentity(album.family, [tracks[0]!.format]), orderedIdentity("test", ["track"])];

export function storesForJobs(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  return {
    db, jobs,
    itemJobs: itemJobs(db, jobs),
    operations: operations(db, guard),
    identity: identity(db, guard),
    notifications: notifications(db, guard),
    settings: settings(db, guard),
    assets: assets(db, jobs),
    bookReleases: bookReleases(db, guard),
    bookTorrents: bookTorrents(db, guard),
    catalog: catalog(db, jobs),
    chapters: chapters(db, guard),
    downloads: downloads(db, jobs),
    testRequests: testRequests(db, jobs),
    movieSeerr: movieSeerr(db, guard),
    movieShadow: movieShadow(db, jobs),
    movies: movies(db, guard),
    screenIssues: screenIssues(db, guard),
    tv: tv(db, guard),
    tvShadow: tvShadow(db, jobs),
    contentLoss: contentLoss(db, jobs),
    intake: intake(db, guard),
    rankings: rankings(db, guard),
    recoveryCommands: recoveryCommands(db, guard),
    registrations: registrations(db, guard),
    retention: retention(db, guard),
    selections: selections(db, guard),
    tvRetention: tvRetention(db, guard),
    crossSeed: crossSeed(db, guard),
    registrationCache: registrationCache(db, jobs),
    releaseHealth: releaseHealth(db, guard),
    releaseInbox: releaseInbox(db, guard),
    reuse: reuse(db, jobs),
    trackerAnnounces: trackerAnnounces(db, guard),
    transferMetrics: transferMetrics(db, jobs),
    transfers: transfers(db, guard),
    acquisitionLatency: acquisitionLatency(db, jobs),
    activityReads: activityReads(db),
    getHealthSummary: getHealthSummary(db, jobs),
    readHomeRecent: readHomeRecent(db),
    readMigrationCoverage: readMigrationCoverage(db),
    readRecoveryInventory: readRecoveryInventory(db),
    readStewardshipInventory: readStewardshipInventory(db),
    readStewardshipTitles: readStewardshipTitles(db),
    readTorrentRetirementConsumers: readTorrentRetirementConsumers(db),
    retentionInventory: retentionInventory(db),
    setStewardshipBindingProof: setStewardshipBindingProof(db, jobs),
  };
}
