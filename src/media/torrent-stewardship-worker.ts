import type { StewardshipCollectResult } from "./torrent-stewardship-types";
import { processTorrentRetirements, retirementWake, type RetirementPass } from "./torrent-retirement-worker";
import { processOptimisticCrossSeeds, reconcileTvCrossSeedCoverage, type SeedMonitor } from "./cross-seed-monitor";

type Collection = {
  log(message: string): void;
  rotation?: {
    reconcile(): Promise<{ cached: number; registered: number } | null>;
    defer(): void;
  };
  collect(): Promise<StewardshipCollectResult>;
  sweep: Parameters<typeof processTorrentRetirements>[1];
  monitor: SeedMonitor;
  coverage: Parameters<typeof reconcileTvCrossSeedCoverage>[0];
};
type Work = { retirement: RetirementPass; collection?: Collection };
type Wake = { id: string; workId: string; stage: string };

export async function processStewardshipCollection(work: Work, wake: Wake | undefined) {
  const { retirement, collection } = work;
  const { active } = retirement;
  active();
  if (wake) return retirementWake(retirement, { id: wake.id, workId: wake.workId }, wake.stage);
  if (!collection) throw Error("Missing stewardship collection");
  const { rotation, log } = collection;
  if (rotation) {
    try {
      const result = await rotation.reconcile();
      active();
      if (!result) rotation.defer();
      else if (result.cached || result.registered)
        log(`[stewardship] Rotated tracker announces: cache=${result.cached} registrations=${result.registered}`);
    } catch {
      active();
      rotation.defer();
      log("[stewardship] Tracker announce rotation deferred; will retry on the next collection.");
    }
  }
  active();
  const result = await collection.collect();
  active();
  if (result.unavailableReason)
    log(`[stewardship] ${result.unavailableReason} Observation will retry on the next scheduled collection.`);
  await processTorrentRetirements(retirement, collection.sweep, { source: result.source, offset: result.offset });
  active();
  await processOptimisticCrossSeeds(collection.monitor);
  await reconcileTvCrossSeedCoverage(collection.coverage);
  return "done" as const;
}
