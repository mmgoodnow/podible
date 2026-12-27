import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { RegistrationCache } from "../../db/registration-cache";
import { TorrentRecordsRepo } from "../../db/torrent-records";
import { CrossSeedRepo } from "../../media/cross-seed-state";
import { registrationPolicy } from "../../media/registration-policy";
import { ReleaseHealthRepo } from "../../media/release-health";
import { ReleaseInboxRepo } from "../../media/release-inbox";
import { reserveReuseTorrent } from "../../media/reuse-registration";
import type { TorrentRef } from "../../media/torrent-client";
import { TrackerAnnounceState } from "../../media/tracker-announce-state";
import { TransferMetricsRepo } from "../../media/transfer-metrics";
import { settings } from "./accounts";

export function trackerAnnounces(db: Database, beforeWrite?: () => void) {
  return new TrackerAnnounceState(db, beforeWrite);
}

export function crossSeed(db: Database, beforeWrite?: () => void) {
  return new CrossSeedRepo(db, beforeWrite);
}

export function releaseHealth(db: Database, beforeWrite?: () => void) {
  return new ReleaseHealthRepo(db, beforeWrite);
}

export function transfers(db: Database, beforeWrite?: () => void) {
  return new TorrentRecordsRepo(db, beforeWrite);
}

export function releaseInbox(db: Database, beforeWrite?: () => void) {
  return new ReleaseInboxRepo(db, beforeWrite);
}

export function transferMetrics(db: Database, jobs: LibraryStore) {
  const guard = jobs.writeFence(db);
  const config = settings(db, guard);
  return new TransferMetricsRepo(db, guard, jobs.getJob.bind(jobs), () => config.readSettings()?.prowlarr.url ?? null);
}

export function registrationCache(db: Database, jobs: LibraryStore) {
  const guard = jobs.writeFence(db);
  return new RegistrationCache(db, guard, registrationPolicy({
    trackerAnnounces: trackerAnnounces(db, guard),
    transferMetrics: transferMetrics(db, jobs),
  }));
}

export function reuse(db: Database, jobs: LibraryStore) {
  const guard = jobs.writeFence(db);
  const records = transfers(db, guard);
  return {
    reuseTorrent: (ref: TorrentRef) => records.get(ref.clientId, ref.nativeId),
    reserveReuseTorrent: reserveReuseTorrent.bind(null, db, {
      transaction: jobs.transaction.bind(jobs),
      crossSeed: crossSeed(db, guard),
      transfers: records,
    }),
  };
}
