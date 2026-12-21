import { inspectMetainfo } from "./metainfo";
import type { TrackerAnnounceState } from "./tracker-announce-state";
import type { TransferMetricsRepo } from "./transfer-metrics";

type MetainfoPolicy = {
  trackerAnnounces: Pick<TrackerAnnounceState, "initialize" | "recordFetch" | "currentMetainfo">;
  transferMetrics: Pick<TransferMetricsRepo, "learnMetainfo">;
};

export function registrationPolicy({ trackerAnnounces, transferMetrics }: MetainfoPolicy) {
  const initialize = trackerAnnounces.initialize.bind(trackerAnnounces);
  const recordFetch = trackerAnnounces.recordFetch.bind(trackerAnnounces);
  const currentMetainfo = trackerAnnounces.currentMetainfo.bind(trackerAnnounces);
  const learnMetainfo = transferMetrics.learnMetainfo.bind(transferMetrics);
  return {
    inspect: inspectMetainfo,
    beforeFetch: initialize,
    stored(key: string, provider: string | null, bytes: Uint8Array, at: string, url: string, fetched: boolean) {
      learnMetainfo(bytes, provider, at, url);
      if (!fetched || !provider) return bytes;
      recordFetch(provider, key, bytes);
      return currentMetainfo(provider, bytes);
    },
  };
}
