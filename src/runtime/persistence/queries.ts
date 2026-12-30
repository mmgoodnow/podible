import { fileLocations } from "../../media/file-locations";
import { sql, typedGet } from "@podible/database";
import { displacement, nextDisplaced } from "@podible/lifecycle/retirement";
import type { Database } from "bun:sqlite";
import { settings } from "./accounts";
import { ActivityReads } from "../../activity-reads";
import { claimAcquisitionLatency, readAcquisitionEventTime } from "../../db/acquisition-latency";
import { healthSummary } from "../../db/health-summary";
import type { LibraryStore } from "../../db/library-store";
import { setStewardshipBindingProof as saveProof, type StewardshipProof } from "../../db/lifecycle/transfers";
import { retentionInventory as inventory } from "../../db/retention-inventory";
import { readHomeRecent as recent } from "../../media/home-recent";
import { readMigrationCoverage as coverage } from "../../media/library-migration";
import { readRecoveryInventory as recovery } from "../../media/recovery-query";
import { readStewardshipInventory as stewardship } from "../../media/stewardship-inventory";
import { readStewardshipTitles as titles } from "../../media/stewardship-titles";
import { readConsumerCount } from "../../media/torrent-retirement-query";

export const activityReads = (db: Database) => new ActivityReads(db);
export const retentionInventory = (db: Database) => inventory.bind(null, db, fileLocations);
export const readTorrentRetirementConsumers = (db: Database) => readConsumerCount.bind(null, db);
export const readHomeRecent = (db: Database) => recent.bind(null, db);
export const readMigrationCoverage = (db: Database) => coverage.bind(null, db);
// Schedule the same population that the transfer observer pages through.
// Permission to act on any one registration is checked under its lock.
export const hasRegisteredTransfers=(db:Database)=>!!typedGet(db,
  sql`SELECT 1 FROM lifecycle_transfers WHERE registration_id IS NOT NULL LIMIT 1`);
export const readStewardshipInventory = (db: Database) => stewardship.bind(null, db);
export const readStewardshipTitles = (db: Database) => titles.bind(null, db);
export const readRecoveryInventory = (db: Database) => recovery.bind(null, db);

export function getHealthSummary(db: Database, jobs: LibraryStore) {
  jobs.writeFence(db);
  return () => healthSummary(db, jobs.healthStatuses());
}

export function setStewardshipBindingProof(db: Database, jobs: LibraryStore) {
  jobs.writeFence(db);
  return (clientId: string, hash: string, proof: StewardshipProof) =>
    jobs.transaction(() => saveProof(db, clientId, hash, proof));
}

export function acquisitionLatency(db: Database, jobs: LibraryStore) {
  return publicationLatency(db,jobs.writeFence(db));
}

export function publicationLatency(db:Database, guard:()=>void) {
  const state = settings(db, guard);
  return {
    transaction: state.transaction.bind(state),
    getJsonState: state.getJsonState.bind(state),
    setJsonState: state.setJsonState.bind(state),
    claimAcquisitionLatency: (media: "movie" | "tv", id: number) =>
      state.transaction(() => claimAcquisitionLatency(db, media, id)),
    readAcquisitionEventTime: readAcquisitionEventTime.bind(null, db),
  };
}

export const readDisplacement = (db: Database) => displacement.bind(null,db);
export const readNextDisplaced = (db: Database) => nextDisplaced.bind(null,db);
